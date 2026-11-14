"""WikiStream streaming job — the single processing path of the Kappa architecture.

    Kafka (wikimedia-recentchange)
        └─ parse + enrich ─┬─ query "cassandra-ledger"     -> Cassandra (3 tables)
                           └─ query "elasticsearch-index"  -> Elasticsearch (+ geo)

The two queries are independent — own Kafka offsets, own checkpoint — and
supervised separately: when a sink is unavailable its query fails and is
restarted from its checkpoint until the sink is back, while the other query
keeps running. Spark settings live in spark-defaults.conf; job settings in
environment variables (see settings.py).
"""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from wikistream.settings import Settings
from wikistream.sinks import BatchWriter, cassandra_writer, elasticsearch_writer
from wikistream.transforms import enrich, parse_events

LOG = logging.getLogger("wikistream")

QUERY_CHECK_SECONDS = 10


def read_events(spark: SparkSession, settings: Settings) -> DataFrame:
    kafka_records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic)
        # First run only: afterwards the checkpoint decides where to resume.
        .option("startingOffsets", "earliest")
        # Bound each micro-batch so that catching up after downtime is a
        # sequence of small batches rather than one huge one.
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        # If the job was down for longer than Kafka's retention, resume from
        # what is left instead of refusing to start.
        .option("failOnDataLoss", "false")
        .load()
    )
    return enrich(parse_events(kafka_records))


def start_query(
    events: DataFrame, name: str, writer: BatchWriter, trigger: str, settings: Settings
) -> StreamingQuery:
    # Each query gets its own FAIR scheduler pool so neither starves the other.
    events.sparkSession.sparkContext.setLocalProperty("spark.scheduler.pool", name)
    query = (
        events.writeStream.queryName(name)
        .foreachBatch(writer)
        .option("checkpointLocation", f"{settings.checkpoint_root}/{name}")
        .trigger(processingTime=trigger)
        .start()
    )
    LOG.info("Started query %s (trigger: %s)", name, trigger)
    return query


def supervise(spark: SparkSession, starters: dict[str, Callable[[], StreamingQuery]]) -> None:
    """Keep every query running; return only when Spark itself is gone.

    A query that fails (typically: its sink is unreachable) is restarted from
    its checkpoint, so it resumes exactly where it stopped and replays
    nothing it had committed. The other queries are not touched.
    """
    queries = {name: start() for name, start in starters.items()}
    while not spark.sparkContext._jsc.sc().isStopped():
        time.sleep(QUERY_CHECK_SECONDS)
        for name, query in queries.items():
            if query.isActive:
                continue
            error = query.exception()
            reason = str(error).splitlines()[0] if error else "stopped"
            LOG.error("Query %s terminated (%s); restarting it from its checkpoint", name, reason)
            try:
                queries[name] = starters[name]()
            except Exception:  # e.g. the context is shutting down; re-evaluated next loop
                LOG.exception("Could not restart query %s", name)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = Settings.from_env()
    spark = SparkSession.builder.appName("wikistream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    events = read_events(spark, settings)
    # Writers are built once: their state (the coordinates cache) survives
    # the restart of a query.
    to_cassandra = cassandra_writer(settings)
    to_elasticsearch = elasticsearch_writer(settings)
    supervise(
        spark,
        {
            "cassandra-ledger": lambda: start_query(
                events, "cassandra-ledger", to_cassandra, settings.cassandra_trigger, settings
            ),
            "elasticsearch-index": lambda: start_query(
                events, "elasticsearch-index", to_elasticsearch,
                settings.elasticsearch_trigger, settings,
            ),
        },
    )  # fmt: skip

    # Crash-only: the Spark context is gone, so exit non-zero. Kubernetes
    # restarts the driver and both queries resume from their checkpoints.
    LOG.error("The Spark context has stopped; exiting so the driver restarts")
    return 1


if __name__ == "__main__":
    sys.exit(main())
