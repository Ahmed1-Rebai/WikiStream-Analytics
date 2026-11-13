"""WikiStream streaming job — the single processing path of the Kappa architecture.

    Kafka (wikimedia-recentchange)
        └─ parse + enrich ─┬─ query "cassandra-ledger"     -> Cassandra (3 tables)
                           └─ query "elasticsearch-index"  -> Elasticsearch (+ geo)

The two queries are independent — own Kafka offsets, own checkpoint — so an
unavailable sink never holds back the other one. Spark settings live in
spark-defaults.conf; job settings in environment variables (see settings.py).
"""

from __future__ import annotations

import logging
import sys

from pyspark.sql import DataFrame, SparkSession

from wikistream.settings import Settings
from wikistream.sinks import BatchWriter, cassandra_writer, elasticsearch_writer
from wikistream.transforms import enrich, parse_events

LOG = logging.getLogger("wikistream")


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
) -> None:
    # Each query gets its own FAIR scheduler pool so neither starves the other.
    events.sparkSession.sparkContext.setLocalProperty("spark.scheduler.pool", name)
    (
        events.writeStream.queryName(name)
        .foreachBatch(writer)
        .option("checkpointLocation", f"{settings.checkpoint_root}/{name}")
        .trigger(processingTime=trigger)
        .start()
    )
    LOG.info("Started query %s (trigger: %s)", name, trigger)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = Settings.from_env()
    spark = SparkSession.builder.appName("wikistream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    events = read_events(spark, settings)
    start_query(
        events, "cassandra-ledger", cassandra_writer(settings),
        settings.cassandra_trigger, settings,
    )  # fmt: skip
    start_query(
        events, "elasticsearch-index", elasticsearch_writer(settings),
        settings.elasticsearch_trigger, settings,
    )  # fmt: skip

    # Crash-only: if either query dies, exit non-zero. Kubernetes restarts the
    # driver and both queries resume from their checkpoints.
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in spark.streams.active:
            query.stop()
    LOG.error("A streaming query terminated; exiting so the driver restarts")
    return 1


if __name__ == "__main__":
    sys.exit(main())
