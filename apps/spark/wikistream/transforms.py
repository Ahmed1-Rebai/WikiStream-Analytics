"""Pure DataFrame transformations: raw Kafka records -> clean, enriched events.

Nothing here touches a source or a sink, so every function can be unit-tested
on a static DataFrame.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Only the fields the pipeline uses. The untouched payload is kept alongside
# as `event_json`, so nothing Wikimedia sent is ever lost.
EVENT_SCHEMA = T.StructType(
    [
        T.StructField(
            "meta",
            T.StructType(
                [
                    T.StructField("id", T.StringType()),
                    T.StructField("dt", T.StringType()),
                    T.StructField("domain", T.StringType()),
                ]
            ),
        ),
        T.StructField("type", T.StringType()),
        T.StructField("namespace", T.IntegerType()),
        T.StructField("title", T.StringType()),
        T.StructField("title_url", T.StringType()),
        T.StructField("comment", T.StringType()),
        T.StructField("timestamp", T.LongType()),
        T.StructField("user", T.StringType()),
        T.StructField("bot", T.BooleanType()),
        T.StructField("minor", T.BooleanType()),
        T.StructField("patrolled", T.BooleanType()),
        T.StructField(
            "length",
            T.StructType(
                [T.StructField("old", T.LongType()), T.StructField("new", T.LongType())]
            ),
        ),
        T.StructField(
            "revision",
            T.StructType(
                [T.StructField("old", T.LongType()), T.StructField("new", T.LongType())]
            ),
        ),
        T.StructField("server_name", T.StringType()),
        T.StructField("wiki", T.StringType()),
    ]
)

IPV4_PATTERN = r"^(?:\d{1,3}\.){3}\d{1,3}$"
IPV6_PATTERN = r"^(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}$"
# Temporary accounts (e.g. "~2026-12345-67") replaced public IP addresses for
# logged-out editors on Wikimedia wikis.
TEMPORARY_ACCOUNT_PATTERN = r"^~\d{4}-"


def parse_events(kafka_records: DataFrame) -> DataFrame:
    """Decode Kafka values and drop what is not a usable recent-change event.

    Dropped: malformed JSON, events without an id or a wiki, and Wikimedia's
    synthetic "canary" heartbeats.
    """
    return (
        kafka_records.select(F.col("value").cast("string").alias("event_json"))
        .withColumn("event", F.from_json("event_json", EVENT_SCHEMA))
        .where(
            F.col("event.meta.id").isNotNull()
            & F.col("event.wiki").isNotNull()
            & (F.coalesce(F.col("event.meta.domain"), F.lit("")) != "canary")
        )
    )


def user_kind(user: Column, bot: Column) -> Column:
    """Classify the contributor: bot, anonymous (IP), temporary or registered."""
    return (
        F.when(bot, "bot")
        .when(user.rlike(IPV4_PATTERN) | user.rlike(IPV6_PATTERN), "anonymous")
        .when(user.rlike(TEMPORARY_ACCOUNT_PATTERN), "temporary")
        .otherwise("registered")
    )


def project_and_language(server_name: Column) -> tuple[Column, Column]:
    """Split a host name into (project, language).

    en.wikipedia.org      -> ("wikipedia", "en")
    commons.wikimedia.org -> ("commons", null)
    www.wikidata.org      -> ("wikidata", null)
    """
    parts = F.split(server_name, r"\.")
    first, second = parts.getItem(0), parts.getItem(1)
    well_formed = F.size(parts) == 3
    multilingual = well_formed & (second != "wikimedia") & (first != "www")
    project = F.when(~well_formed, None).when(second == "wikimedia", first).otherwise(second)
    language = F.when(multilingual, first)
    return project, language


def enrich(parsed: DataFrame) -> DataFrame:
    """Flatten parsed events into the pipeline's canonical columns."""
    event = F.col("event")
    # meta.dt is the authoritative event time (ISO-8601, millisecond
    # precision); `timestamp` (epoch seconds) is the fallback.
    event_time = F.coalesce(
        event["meta"]["dt"].cast("timestamp"), F.timestamp_seconds(event["timestamp"])
    )
    bot = F.coalesce(event["bot"], F.lit(False))
    project, language = project_and_language(event["server_name"])

    return parsed.select(
        event["meta"]["id"].alias("event_id"),
        event_time.alias("event_time"),
        F.date_trunc("hour", event_time).alias("event_hour"),
        F.to_date(event_time).alias("event_day"),
        event["type"].alias("event_type"),
        event["wiki"].alias("wiki"),
        event["server_name"].alias("server_name"),
        project.alias("project"),
        language.alias("language"),
        event["namespace"].alias("namespace"),
        event["title"].alias("title"),
        event["title_url"].alias("title_url"),
        event["comment"].alias("comment"),
        event["user"].alias("user"),
        user_kind(event["user"], bot).alias("user_kind"),
        bot.alias("bot"),
        F.coalesce(event["minor"], F.lit(False)).alias("minor"),
        event["patrolled"].alias("patrolled"),
        event["length"]["old"].alias("length_old"),
        event["length"]["new"].alias("length_new"),
        # A page creation has no previous length: its delta is its full size.
        (event["length"]["new"] - F.coalesce(event["length"]["old"], F.lit(0))).alias(
            "length_delta"
        ),
        event["revision"]["old"].alias("revision_old"),
        event["revision"]["new"].alias("revision_new"),
        F.col("event_json"),
    ).where(F.col("event_time").isNotNull())
