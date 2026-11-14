import json
from datetime import date, datetime

import pytest

from wikistream.transforms import enrich, parse_events


def recent_change(**overrides):
    event = {
        "meta": {
            "id": "e8b7511c-a801-4d54-ba9f-6aba38d5ae28",
            "dt": "2026-11-13T22:42:14.126Z",
            "domain": "en.wikipedia.org",
        },
        "type": "edit",
        "namespace": 0,
        "title": "Tunis",
        "title_url": "https://en.wikipedia.org/wiki/Tunis",
        "comment": "copyedit",
        "timestamp": 1794609734,
        "user": "Alice",
        "bot": False,
        "minor": False,
        "length": {"old": 100, "new": 160},
        "revision": {"old": 10, "new": 11},
        "server_name": "en.wikipedia.org",
        "wiki": "enwiki",
    }
    event.update(overrides)
    return event


def process(spark, *payloads):
    values = [(json.dumps(p).encode() if not isinstance(p, bytes) else p,) for p in payloads]
    records = spark.createDataFrame(values, "value binary")
    return enrich(parse_events(records)).collect()


def test_event_is_flattened_into_canonical_columns(spark):
    (row,) = process(spark, recent_change())

    assert row.event_id == "e8b7511c-a801-4d54-ba9f-6aba38d5ae28"
    assert row.event_time == datetime(2026, 11, 13, 22, 42, 14, 126000)
    assert row.event_hour == datetime(2026, 11, 13, 22, 0, 0)
    assert row.event_day == date(2026, 11, 13)
    assert (row.wiki, row.project, row.language) == ("enwiki", "wikipedia", "en")
    assert (row.length_old, row.length_new, row.length_delta) == (100, 160, 60)
    assert json.loads(row.event_json)["title"] == "Tunis"


def test_unusable_records_are_dropped(spark):
    rows = process(
        spark,
        b"{not json",
        recent_change(
            meta={"id": None, "dt": "2026-11-13T22:42:14Z", "domain": "en.wikipedia.org"}
        ),
        recent_change(meta={"id": "canary-1", "dt": "2026-11-13T22:42:14Z", "domain": "canary"}),
        recent_change(wiki=None),
        recent_change(),
    )

    assert [row.wiki for row in rows] == ["enwiki"]


@pytest.mark.parametrize(
    ("user", "bot", "expected"),
    [
        ("CitationBot", True, "bot"),
        ("192.0.2.17", False, "anonymous"),
        ("2001:db8::ff00:42:8329", False, "anonymous"),
        ("~2026-58213-4", False, "temporary"),
        ("Alice", False, "registered"),
        ("Alice:Bob", False, "registered"),
    ],
)
def test_user_kind(spark, user, bot, expected):
    (row,) = process(spark, recent_change(user=user, bot=bot))

    assert row.user_kind == expected


@pytest.mark.parametrize(
    ("server_name", "project", "language"),
    [
        ("fr.wiktionary.org", "wiktionary", "fr"),
        ("commons.wikimedia.org", "commons", None),
        ("www.wikidata.org", "wikidata", None),
        ("zh-min-nan.wikipedia.org", "wikipedia", "zh-min-nan"),
    ],
)
def test_project_and_language(spark, server_name, project, language):
    (row,) = process(spark, recent_change(server_name=server_name))

    assert (row.project, row.language) == (project, language)


def test_page_creation_delta_is_its_full_length(spark):
    (row,) = process(spark, recent_change(type="new", length={"new": 512}))

    assert (row.length_old, row.length_delta) == (None, 512)


def test_log_events_without_length_or_flags_get_defaults(spark):
    event = recent_change(type="log")
    for field in ("length", "revision", "minor", "bot"):
        del event[field]

    (row,) = process(spark, event)

    assert (row.bot, row.minor, row.length_delta) == (False, False, None)


def test_epoch_timestamp_is_the_fallback_event_time(spark):
    (row,) = process(spark, recent_change(meta={"id": "x", "domain": "en.wikipedia.org"}))

    assert row.event_time == datetime(2026, 11, 13, 22, 42, 14)
