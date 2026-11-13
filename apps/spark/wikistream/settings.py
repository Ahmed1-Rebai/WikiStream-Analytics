"""Job configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _flag(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    # Source
    kafka_bootstrap_servers: str
    kafka_topic: str
    max_offsets_per_trigger: int
    # Checkpoints (one sub-directory per sink)
    checkpoint_root: str
    # Cassandra sink
    cassandra_keyspace: str
    cassandra_trigger: str
    # Elasticsearch sink
    elasticsearch_nodes: str
    elasticsearch_index_prefix: str
    elasticsearch_trigger: str
    elasticsearch_exclude_minor: bool
    # Article geolocation
    geo_enabled: bool
    geo_max_titles_per_batch: int
    geo_requests_per_minute: int
    geo_user_agent: str
    geo_timeout_seconds: float

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "wikimedia-recentchange"),
            max_offsets_per_trigger=int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000")),
            checkpoint_root=os.getenv("CHECKPOINT_ROOT", "/var/lib/wikistream/checkpoints"),
            cassandra_keyspace=os.getenv("CASSANDRA_KEYSPACE", "wikistream"),
            cassandra_trigger=os.getenv("CASSANDRA_TRIGGER", "5 seconds"),
            elasticsearch_nodes=os.getenv("ELASTICSEARCH_NODES", "elasticsearch"),
            elasticsearch_index_prefix=os.getenv("ELASTICSEARCH_INDEX_PREFIX", "wikimedia-events"),
            elasticsearch_trigger=os.getenv("ELASTICSEARCH_TRIGGER", "15 seconds"),
            elasticsearch_exclude_minor=_flag("ELASTICSEARCH_EXCLUDE_MINOR", "true"),
            geo_enabled=_flag("GEO_ENABLED", "true"),
            geo_max_titles_per_batch=int(os.getenv("GEO_MAX_TITLES_PER_BATCH", "400")),
            geo_requests_per_minute=int(os.getenv("GEO_REQUESTS_PER_MINUTE", "8")),
            geo_user_agent=os.getenv(
                "WIKIMEDIA_USER_AGENT", "WikiStreamAnalytics/1.0 (educational project)"
            ),
            geo_timeout_seconds=float(os.getenv("GEO_TIMEOUT_SECONDS", "5")),
        )
