from wikistream import geo


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class RecordingApi:
    """Stands in for fetch_coordinates: records calls, answers from a table."""

    def __init__(self, coordinates=None, failure=None):
        self.calls = []
        self._coordinates = coordinates or {}
        self._failure = failure

    def __call__(self, server_name, titles, user_agent, timeout):
        self.calls.append((server_name, list(titles)))
        if self._failure is not None:
            raise self._failure
        return {title: self._coordinates[title] for title in titles if title in self._coordinates}


def resolver(api, requests_per_minute=10, clock=None):
    return geo.CoordinateResolver(
        "agent", requests_per_minute, fetch=api, clock=clock or FakeClock()
    )


def test_parse_coordinates_keeps_valid_earth_coordinates():
    payload = {
        "query": {
            "normalized": [{"from": "tunis", "to": "Tunis"}],
            "pages": [
                {"title": "Tunis", "coordinates": [{"lat": 36.8, "lon": 10.18, "globe": "earth"}]},
                {
                    "title": "Olympus Mons",
                    "coordinates": [{"lat": 18.65, "lon": 226.2, "globe": "mars"}],
                },
                {"title": "Broken", "coordinates": [{"lat": 123.0, "lon": 10.0}]},
                {"title": "Philosophy"},
            ],
        }
    }

    assert geo.parse_coordinates(payload) == {"Tunis": (36.8, 10.18), "tunis": (36.8, 10.18)}


def test_requests_are_only_sent_to_allow_listed_hosts():
    assert geo.fetch_coordinates("evil.example.org", ["Tunis"], "agent", 1) == {}
    assert geo.fetch_coordinates("en.wikipedia.org.evil.example", ["Tunis"], "agent", 1) == {}


def test_titles_are_batched_per_wiki_and_results_cached():
    api = RecordingApi({"Tunis": (36.8, 10.18)})
    resolve = resolver(api).resolve
    pages = [
        ("fr.wikipedia.org", "Tunis"),
        ("fr.wikipedia.org", "Philosophie"),
        ("en.wikipedia.org", "Tunis"),
    ]

    assert sorted(resolve(pages)) == [
        ("en.wikipedia.org", "Tunis", 36.8, 10.18),
        ("fr.wikipedia.org", "Tunis", 36.8, 10.18),
    ]
    assert api.calls == [
        ("fr.wikipedia.org", ["Tunis", "Philosophie"]),
        ("en.wikipedia.org", ["Tunis"]),
    ]

    # Second pass: hits and "no coordinates" are both served from the cache.
    assert len(resolve(pages)) == 2
    assert len(api.calls) == 2


def test_requests_hold_at_most_fifty_titles():
    api = RecordingApi()

    resolver(api, requests_per_minute=200).resolve(
        [("en.wikipedia.org", f"Page {i}") for i in range(120)]
    )

    assert [len(titles) for _, titles in api.calls] == [50, 50, 20]


def test_long_titles_are_split_to_keep_the_url_short():
    titles = ["Ж" * 200 for _ in range(10)]  # each one is 1200 characters once URL-encoded

    assert [len(chunk) for chunk in geo.title_chunks(titles)] == [4, 4, 2]


def test_budget_is_spent_on_the_busiest_wikis_first():
    api = RecordingApi()
    pages = [("fi.wikipedia.org", "A")] + [("en.wikipedia.org", f"Page {i}") for i in range(3)]

    resolver(api, requests_per_minute=4).resolve(pages)  # 4/min: one request at a time

    assert [server for server, _ in api.calls] == ["en.wikipedia.org"]


def test_request_budget_is_paced_evenly_over_the_minute():
    clock, api = FakeClock(), RecordingApi()
    resolve = resolver(api, requests_per_minute=8, clock=clock).resolve
    titles = iter(f"Page {i}" for i in range(100))

    def requests_made_during(seconds):
        before = len(api.calls)
        for _ in range(seconds):
            clock.now += 1
            resolve([("en.wikipedia.org", next(titles))])
        return len(api.calls) - before

    assert requests_made_during(1) == 1
    assert requests_made_during(1) == 1  # burst of two (a quarter of the minute's budget)
    assert requests_made_during(5) == 0  # then the bucket is empty
    assert requests_made_during(60) == 8  # and refills at 8 requests per minute


def test_rate_limited_api_pauses_lookups_for_retry_after():
    clock = FakeClock()
    api = RecordingApi(failure=geo.ApiUnavailable("HTTP 429", retry_after=120))
    resolve = resolver(api, clock=clock).resolve

    assert resolve([("en.wikipedia.org", "Tunis")]) == []  # never raises
    clock.now += 119
    resolve([("en.wikipedia.org", "Tunis")])
    assert len(api.calls) == 1  # still paused

    clock.now += 2
    resolve([("en.wikipedia.org", "Tunis")])
    assert len(api.calls) == 2  # not cached as "no coordinates": asked again


def test_events_get_coordinates_only_when_geolocatable_and_located(spark):
    events = spark.createDataFrame(
        [
            ("en.wikipedia.org", "Tunis", "wikipedia", 0, "edit", False),
            ("en.wikipedia.org", "Philosophy", "wikipedia", 0, "edit", False),
            ("en.wikipedia.org", "Talk:Tunis", "wikipedia", 1, "edit", False),
            ("www.wikidata.org", "Q3572", "wikidata", 0, "edit", False),
            ("fr.wikipedia.org", "Sfax", "wikipedia", 0, "edit", True),
        ],
        "server_name string, title string, project string, namespace int, event_type string, bot boolean",
    )
    api = RecordingApi({"Tunis": (36.8, 10.18), "Sfax": (34.74, 10.76)})

    rows = geo.attach_article_coordinates(events, resolver(api), max_titles=100).collect()

    assert {row.title: row.latitude for row in rows} == {
        "Tunis": 36.8, "Philosophy": None, "Talk:Tunis": None, "Q3572": None, "Sfax": None,
    }  # fmt: skip
    assert api.calls == [("en.wikipedia.org", ["Tunis", "Philosophy"])] or api.calls == [
        ("en.wikipedia.org", ["Philosophy", "Tunis"])
    ]


def test_geolocation_can_be_switched_off(spark):
    events = spark.createDataFrame(
        [("en.wikipedia.org", "Tunis", "wikipedia", 0, "edit", False)],
        "server_name string, title string, project string, namespace int, event_type string, bot boolean",
    )

    (row,) = geo.attach_article_coordinates(events, None, max_titles=100).collect()

    assert (row.latitude, row.longitude) == (None, None)
