"""Geolocation of edited articles.

Wikimedia no longer publishes the IP address of logged-out editors (they now
appear as temporary accounts), so contributors cannot be geolocated. The
pipeline locates the *subject* of the edit instead: articles about a place
carry coordinates, served by the MediaWiki API (`prop=coordinates`).

That API is a shared, rate-limited resource (10 requests per minute for
clients without contact details in their User-Agent, 200 with them), so the
calls are centralised on the driver, behind one rate limiter and one cache,
rather than fanned out to the executors. The step is best effort by design:
a title that cannot be looked up simply has no coordinates, and no API
failure ever fails a micro-batch.
"""

from __future__ import annotations

import gzip
import json
import logging
import re
import time
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterable
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOG = logging.getLogger("wikistream.geo")

Coordinates = tuple[float, float]
Located = tuple[str, str, float, float]  # server_name, title, latitude, longitude

GEOLOCATED_PROJECTS = ("wikipedia", "wikivoyage")
MAX_TITLES_PER_REQUEST = 50  # API limit
MAX_TITLES_QUERY_LENGTH = 6000  # keeps the GET URL well under 8 kB
CACHE_MAX_ENTRIES = 100_000
CACHE_TTL_SECONDS = 6 * 3600
DEFAULT_PAUSE_SECONDS = 60
MAX_PAUSE_SECONDS = 900

# Requests only ever go to these hosts, whatever an event claims.
_ALLOWED_HOST = re.compile(r"^[a-z0-9-]+\.(?:wikipedia|wikivoyage)\.org$")

COORDINATES_SCHEMA = T.StructType(
    [
        T.StructField("server_name", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("longitude", T.DoubleType()),
    ]
)


class ApiUnavailable(Exception):
    """The API refused or failed the request; retry after `retry_after` seconds."""

    def __init__(self, reason: str, retry_after: float = DEFAULT_PAUSE_SECONDS) -> None:
        super().__init__(reason)
        self.retry_after = min(max(retry_after, 5.0), MAX_PAUSE_SECONDS)


def parse_coordinates(payload: dict) -> dict[str, Coordinates]:
    """Extract {title: (lat, lon)} from a `prop=coordinates` API response."""
    query = payload.get("query") or {}
    found: dict[str, Coordinates] = {}
    for page in query.get("pages") or []:
        for coordinate in page.get("coordinates") or []:
            latitude, longitude = coordinate.get("lat"), coordinate.get("lon")
            if (
                coordinate.get("globe", "earth") == "earth"
                and isinstance(latitude, (int, float))
                and isinstance(longitude, (int, float))
                and -90 <= latitude <= 90
                and -180 <= longitude <= 180
            ):
                found[page["title"]] = (float(latitude), float(longitude))
                break
    # The API reports results under the canonical title; map them back.
    for alias in query.get("normalized") or []:
        if alias.get("to") in found:
            found[alias["from"]] = found[alias["to"]]
    return found


def _retry_after(headers: object) -> float:
    try:
        return float(headers.get("Retry-After"))  # type: ignore[union-attr]
    except (AttributeError, TypeError, ValueError):
        return DEFAULT_PAUSE_SECONDS


def fetch_coordinates(
    server_name: str, titles: list[str], user_agent: str, timeout: float
) -> dict[str, Coordinates]:
    """Ask one wiki for the primary coordinates of up to 50 titles."""
    if not _ALLOWED_HOST.match(server_name):
        return {}
    query = urlencode(
        {
            "action": "query",
            "prop": "coordinates",
            "coprimary": "primary",
            "colimit": "max",
            "titles": "|".join(titles),
            "format": "json",
            "formatversion": "2",
            # Non-interactive client: step aside when the databases are lagging.
            "maxlag": "5",
        }
    )
    request = Request(
        f"https://{server_name}/w/api.php?{query}",
        headers={
            "User-Agent": user_agent,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        },
    )
    try:
        with urlopen(request, timeout=timeout) as response:  # host is allow-listed above
            body = response.read()
            if response.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            headers = response.headers
    except HTTPError as error:
        raise ApiUnavailable(f"HTTP {error.code}", _retry_after(error.headers)) from error
    except (OSError, ValueError) as error:
        raise ApiUnavailable(f"{type(error).__name__}: {error}") from error

    payload = json.loads(body)
    if "error" in payload:  # e.g. maxlag: reported in the body of an HTTP 200
        raise ApiUnavailable(str(payload["error"].get("code")), _retry_after(headers))
    return parse_coordinates(payload)


def title_chunks(titles: list[str]) -> Iterable[list[str]]:
    """Split titles into requests bounded by count and by URL length."""
    chunk: list[str] = []
    length = 0
    for title in titles:
        encoded = len(quote(title)) + 3  # "%7C" separator
        if chunk and (
            len(chunk) == MAX_TITLES_PER_REQUEST or length + encoded > MAX_TITLES_QUERY_LENGTH
        ):
            yield chunk
            chunk, length = [], 0
        chunk.append(title)
        length += encoded
    if chunk:
        yield chunk


class CoordinateResolver:
    """Resolves article coordinates within a requests-per-minute budget.

    Lives on the driver for the lifetime of the job: its cache (including
    "this article has no coordinates") and its rate limiter span micro-batches.
    """

    def __init__(
        self,
        user_agent: str,
        requests_per_minute: int,
        timeout: float = 5.0,
        fetch: Callable[[str, list[str], str, float], dict[str, Coordinates]] = fetch_coordinates,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._user_agent = user_agent
        self._requests_per_minute = requests_per_minute
        self._timeout = timeout
        self._fetch = fetch
        self._clock = clock
        self._cache: OrderedDict[tuple[str, str], tuple[float, Coordinates | None]] = OrderedDict()
        # Token bucket: refilled continuously at the per-minute rate, holding
        # at most a quarter of a minute's budget. Requests are thus spread
        # evenly over time, so every micro-batch gets its share instead of
        # the first one of each minute taking everything.
        self._refill_per_second = requests_per_minute / 60.0
        self._capacity = max(1.0, requests_per_minute / 4.0)
        self._tokens = self._capacity
        self._refilled_at = clock()
        self._paused_until = 0.0

    def resolve(self, pages: Iterable[tuple[str, str]]) -> list[Located]:
        """Return the coordinates known or obtainable for (server_name, title) pairs."""
        located: list[Located] = []
        pending: dict[str, list[str]] = defaultdict(list)
        for server_name, title in pages:
            hit, coordinates = self._cached((server_name, title))
            if not hit:
                pending[server_name].append(title)
            elif coordinates is not None:
                located.append((server_name, title, *coordinates))

        # Busiest wikis first: each request then resolves as many titles as
        # possible, which is what matters when requests are the scarce unit.
        for server_name in sorted(pending, key=lambda name: len(pending[name]), reverse=True):
            for chunk in title_chunks(pending[server_name]):
                if not self._may_request():
                    return located
                try:
                    found = self._fetch(server_name, chunk, self._user_agent, self._timeout)
                except ApiUnavailable as error:
                    self._paused_until = self._clock() + error.retry_after
                    LOG.warning("Coordinates API unavailable (%s); pausing lookups for %.0f s",
                                error, error.retry_after)  # fmt: skip
                    return located
                for title in chunk:
                    coordinates = found.get(title)
                    self._remember((server_name, title), coordinates)
                    if coordinates is not None:
                        located.append((server_name, title, *coordinates))
        return located

    def _may_request(self) -> bool:
        """Spend one request token if the budget allows."""
        now = self._clock()
        if now < self._paused_until:
            return False
        elapsed = now - self._refilled_at
        self._tokens = min(self._capacity, self._tokens + elapsed * self._refill_per_second)
        self._refilled_at = now
        if self._tokens < 1.0:
            return False
        self._tokens -= 1.0
        return True

    def _cached(self, key: tuple[str, str]) -> tuple[bool, Coordinates | None]:
        entry = self._cache.get(key)
        if entry is None:
            return False, None
        expires_at, coordinates = entry
        if expires_at < self._clock():
            del self._cache[key]
            return False, None
        return True, coordinates

    def _remember(self, key: tuple[str, str], coordinates: Coordinates | None) -> None:
        self._cache[key] = (self._clock() + CACHE_TTL_SECONDS, coordinates)
        self._cache.move_to_end(key)
        while len(self._cache) > CACHE_MAX_ENTRIES:
            self._cache.popitem(last=False)


def is_geolocatable() -> F.Column:
    """Human edits to articles of the projects whose pages carry coordinates."""
    return (
        F.col("project").isin(*GEOLOCATED_PROJECTS)
        & (F.col("namespace") == 0)
        & F.col("event_type").isin("edit", "new")
        & ~F.col("bot")
    )


def attach_article_coordinates(
    events: DataFrame, resolver: CoordinateResolver | None, max_titles: int
) -> DataFrame:
    """Add nullable `latitude` / `longitude` columns to a micro-batch."""
    located: list[Located] = []
    if resolver is not None:
        pages = (
            events.where(is_geolocatable())
            .select("server_name", "title")
            .distinct()
            .limit(max_titles)
            .collect()
        )
        located = resolver.resolve((page.server_name, page.title) for page in pages)
    coordinates = events.sparkSession.createDataFrame(located, COORDINATES_SCHEMA)
    return events.join(F.broadcast(coordinates), ["server_name", "title"], "left")
