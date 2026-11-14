from datetime import date, datetime

from wikistream.sinks import CASSANDRA_TABLES, hold_until, search_documents

EVENT_COLUMNS = (
    "event_id string, event_time timestamp, event_hour timestamp, event_day date, "
    "event_type string, wiki string, server_name string, project string, language string, "
    "namespace int, title string, title_url string, comment string, user string, "
    "user_kind string, bot boolean, minor boolean, patrolled boolean, length_old long, "
    "length_new long, length_delta long, revision_old long, revision_new long, event_json string"
)

EVENT = (
    "id-1",
    datetime(2026, 11, 13, 22, 42, 14),
    datetime(2026, 11, 13, 22),
    date(2026, 11, 13),
    "edit",
    "enwiki",
    "en.wikipedia.org",
    "wikipedia",
    "en",
    0,
    "Tunis",
    "https://en.wikipedia.org/wiki/Tunis",
    "copyedit",
    "Alice",
    "registered",
    False,
    False,
    None,
    100,
    160,
    60,
    10,
    11,
    "{}",
)


def test_cassandra_projections_expose_each_table_primary_key(spark):
    events = spark.createDataFrame([EVENT], EVENT_COLUMNS)
    primary_keys = {
        "wikimedia_events": {"wiki", "event_hour", "event_time", "event_id"},
        "events_by_user": {"username", "event_day", "event_time", "event_id"},
        "events_by_page": {"wiki", "title", "event_time", "event_id"},
    }

    assert set(CASSANDRA_TABLES) == set(primary_keys)
    for table, projection in CASSANDRA_TABLES.items():
        assert primary_keys[table] <= set(projection(events).columns)


def test_rows_with_a_null_partition_key_are_not_written(spark):
    anonymous_log_entry = EVENT[:10] + (None,) + EVENT[11:13] + (None,) + EVENT[14:]
    events = spark.createDataFrame([anonymous_log_entry], EVENT_COLUMNS)

    assert CASSANDRA_TABLES["wikimedia_events"](events).count() == 1
    assert CASSANDRA_TABLES["events_by_user"](events).count() == 0
    assert CASSANDRA_TABLES["events_by_page"](events).count() == 0


def test_search_document_carries_a_geo_point_only_when_located(spark):
    events = spark.createDataFrame(
        [EVENT + (36.8, 10.18), ("id-2",) + EVENT[1:] + (None, None)],
        EVENT_COLUMNS + ", latitude double, longitude double",
    )

    located, unlocated = search_documents(events).orderBy("event_id").collect()

    assert (located.geo.location.lat, located.geo.location.lon, located.geo.source) == (
        36.8,
        10.18,
        "article",
    )
    assert unlocated.geo is None
    assert located.event_day == "2026-11-13"
    assert (located.length.old, located.length.new, located.revision.new) == (100, 160, 11)
    assert located.pipeline_lag_seconds is not None


def test_micro_batch_is_held_until_the_store_is_available():
    answers = iter([False, False, True])
    naps = []

    waited = hold_until(lambda: next(answers), "Elasticsearch", sleep=naps.append)

    assert len(naps) == 2
    assert waited == sum(naps)


def test_available_store_is_not_waited_for():
    naps = []

    assert hold_until(lambda: True, "Elasticsearch", sleep=naps.append) == 0
    assert naps == []
