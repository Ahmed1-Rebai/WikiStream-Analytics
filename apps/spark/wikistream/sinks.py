"""The two sinks of the pipeline, as `foreachBatch` writers.

Both are idempotent, which is what makes the pipeline exactly-once end to
end: Kafka offsets are checkpointed, so a failed micro-batch is replayed; a
replayed event then overwrites itself — same primary key in Cassandra, same
document id in Elasticsearch — instead of being stored twice.
"""

from __future__ import annotations

import logging
import time
from typing import Callable
from urllib.request import urlopen

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from wikistream import geo
from wikistream.settings import Settings

LOG = logging.getLogger("wikistream.sinks")

BatchWriter = Callable[[DataFrame, int], None]


# --- Cassandra: one projection per query table (see schema.cql) -------------

def ledger_rows(events: DataFrame) -> DataFrame:
    """Q1 — wikimedia_events: everything, by (wiki, hour)."""
    return events.select(
        "wiki", "event_hour", "event_time", "event_id", "event_type", "namespace",
        "title", F.col("user").alias("username"), "user_kind", "bot", "minor",
        "comment", "length_old", "length_new", "length_delta", "revision_old",
        "revision_new", "server_name", "event_json",
    )  # fmt: skip


def user_rows(events: DataFrame) -> DataFrame:
    """Q2 — events_by_user: a contributor's activity, by (user, day)."""
    return events.where(F.col("user").isNotNull()).select(
        F.col("user").alias("username"), "event_day", "event_time", "event_id",
        "wiki", "title", "event_type", "user_kind", "length_delta", "comment",
    )  # fmt: skip


def page_rows(events: DataFrame) -> DataFrame:
    """Q3 — events_by_page: the history of one page."""
    return events.where(F.col("title").isNotNull()).select(
        "wiki", "title", "event_time", "event_id", "event_type",
        F.col("user").alias("username"), "user_kind", "length_delta",
        "revision_new", "comment",
    )  # fmt: skip


CASSANDRA_TABLES: dict[str, Callable[[DataFrame], DataFrame]] = {
    "wikimedia_events": ledger_rows,
    "events_by_user": user_rows,
    "events_by_page": page_rows,
}


def cassandra_writer(settings: Settings) -> BatchWriter:
    def write(batch: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        batch.persist()
        try:
            for table, projection in CASSANDRA_TABLES.items():
                (
                    projection(batch)
                    .write.format("org.apache.spark.sql.cassandra")
                    .options(keyspace=settings.cassandra_keyspace, table=table)
                    .mode("append")
                    .save()
                )
            LOG.info(
                "cassandra batch=%d events=%d seconds=%.2f",
                batch_id, batch.count(), time.monotonic() - started,
            )  # fmt: skip
        finally:
            batch.unpersist()

    return write


# --- Elasticsearch ----------------------------------------------------------

AVAILABILITY_CHECK_SECONDS = 5


def elasticsearch_accepts_writes(nodes: str) -> bool:
    """True when the cluster has an elected master (any colour).

    Without a quorum of master nodes Elasticsearch refuses writes (it is a CP
    system); the health API then answers 503, or nothing at all.
    """
    host = nodes.split(",")[0].strip()
    try:
        with urlopen(  # noqa: S310 (cluster-internal URL from configuration)
            f"http://{host}:9200/_cluster/health?timeout=2s&master_timeout=2s", timeout=4
        ) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def hold_until(
    is_available: Callable[[], bool],
    what: str,
    sleep: Callable[[float], None] = time.sleep,
) -> float:
    """Block until `is_available()`; return the seconds spent waiting.

    Used as a circuit breaker in front of a sink. Writing to an unavailable
    store would make every task hang on connection timeouts and take the
    executors away from the other query; holding the micro-batch on the
    driver costs nothing, and the batch goes through unchanged once the
    store is back.
    """
    waited = 0.0
    while not is_available():
        if waited == 0:
            LOG.warning("%s is unavailable; holding the micro-batch until it is back", what)
        sleep(AVAILABILITY_CHECK_SECONDS)
        waited += AVAILABILITY_CHECK_SECONDS
    if waited:
        LOG.warning("%s is back after about %.0f s; resuming", what, waited)
    return waited


def search_documents(events: DataFrame) -> DataFrame:
    """Shape enriched events (with latitude/longitude) as search documents."""
    has_location = F.col("latitude").isNotNull() & F.col("longitude").isNotNull()
    processed_at = F.current_timestamp()
    return events.select(
        "event_id", "event_time",
        F.date_format("event_day", "yyyy-MM-dd").alias("event_day"),
        "event_type", "wiki", "server_name", "project", "language", "namespace",
        "title", "title_url", "comment", "user", "user_kind", "bot", "minor",
        "patrolled",
        F.struct(F.col("length_old").alias("old"), F.col("length_new").alias("new")).alias("length"),
        "length_delta",
        F.struct(F.col("revision_old").alias("old"), F.col("revision_new").alias("new")).alias("revision"),
        F.when(
            has_location,
            F.struct(
                F.struct(F.col("latitude").alias("lat"), F.col("longitude").alias("lon")).alias("location"),
                F.lit("article").alias("source"),
            ),
        ).alias("geo"),
        processed_at.alias("processed_at"),
        # End-to-end latency: from the edit on Wikimedia to this micro-batch.
        ((F.unix_millis(processed_at) - F.unix_millis("event_time")) / 1000.0)
        .cast("float")
        .alias("pipeline_lag_seconds"),
    )  # fmt: skip


def elasticsearch_writer(settings: Settings) -> BatchWriter:
    options = {
        "es.nodes": settings.elasticsearch_nodes,
        # One index per day; the index template supplies the mapping.
        "es.resource": f"{settings.elasticsearch_index_prefix}-{{event_day}}",
        # The event id is the document id: a replay overwrites, never duplicates.
        "es.mapping.id": "event_id",
        "es.write.operation": "index",
        "es.batch.write.retry.count": "6",
        "es.batch.write.retry.wait": "10s",
        # Fail fast if the cluster disappears in the middle of a batch.
        "es.http.timeout": "20s",
        "es.http.retries": "1",
    }

    resolver = (
        geo.CoordinateResolver(
            settings.geo_user_agent,
            settings.geo_requests_per_minute,
            settings.geo_timeout_seconds,
        )
        if settings.geo_enabled
        else None
    )

    def write(batch: DataFrame, batch_id: int) -> None:
        hold_until(
            lambda: elasticsearch_accepts_writes(settings.elasticsearch_nodes), "Elasticsearch"
        )
        started = time.monotonic()
        # The search index is the analytical view: minor edits (typo fixes,
        # formatting) are noise there. The Cassandra ledger keeps them all.
        events = batch.where(~F.col("minor")) if settings.elasticsearch_exclude_minor else batch
        events.persist()
        try:
            documents = search_documents(
                geo.attach_article_coordinates(
                    events, resolver, settings.geo_max_titles_per_batch
                )
            )
            (
                documents.write.format("org.elasticsearch.spark.sql")
                .options(**options)
                .mode("append")
                .save()
            )
            total, geolocated = documents.agg(F.count("*"), F.count("geo")).first()
            LOG.info(
                "elasticsearch batch=%d documents=%d geolocated=%d seconds=%.2f",
                batch_id, total, geolocated, time.monotonic() - started,
            )  # fmt: skip
        finally:
            events.unpersist()

    return write
