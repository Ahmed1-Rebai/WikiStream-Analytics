"""Bridge Wikimedia EventStreams (Server-Sent Events) to Kafka.

Delivery guarantees
-------------------
* The Kafka producer is idempotent (acks=all): broker-side retries never
  duplicate or reorder a record.
* The bridge never loses its place. While running it resumes a dropped
  connection with the SSE ``Last-Event-ID`` header; after a restart it asks
  EventStreams to replay from the timestamp of the newest event already in
  Kafka. A replay may repeat a few events around the boundary: they carry the
  same ``meta.id`` and are deduplicated by the idempotent sinks downstream.
* Any unrecoverable Kafka error terminates the process: Kubernetes restarts
  it and the resume logic above takes over (crash-only design).
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from pathlib import Path

import requests
import sseclient
from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

LOG = logging.getLogger("wikistream.producer")

STREAM_URL = os.getenv(
    "WIKIMEDIA_STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"
)
USER_AGENT = os.getenv(
    "WIKIMEDIA_USER_AGENT", "WikiStreamAnalytics/1.0 (educational project)"
)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "wikimedia-recentchange")
HEARTBEAT_FILE = Path(os.getenv("HEARTBEAT_FILE", "/tmp/producer.heartbeat"))
STATS_INTERVAL_SECONDS = float(os.getenv("STATS_INTERVAL_SECONDS", "30"))
RECONNECT_DELAY_SECONDS = 5
# (connect, read): EventStreams sends data or a keep-alive comment every few
# seconds, so a silent minute means the connection is dead.
HTTP_TIMEOUT_SECONDS = (10, 60)


def partition_key(event: dict) -> bytes:
    """Key records by wiki so that each wiki's events stay ordered."""
    key = event.get("wiki") or event.get("meta", {}).get("domain") or "unknown"
    return str(key).encode("utf-8")


def newest_event_timestamp() -> str | None:
    """Return ``meta.dt`` of the newest event already stored in the topic."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "wikistream-producer-resume",
            "enable.auto.commit": False,
        }
    )
    try:
        while True:
            topic = consumer.list_topics(TOPIC, timeout=30).topics[TOPIC]
            if topic.error is None and topic.partitions:
                break
            LOG.info("Topic %s is not available yet; retrying", TOPIC)
            time.sleep(RECONNECT_DELAY_SECONDS)

        last_records = []
        for partition in topic.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition), timeout=30
            )
            if high > low:
                last_records.append(TopicPartition(TOPIC, partition, high - 1))
        if not last_records:
            return None

        consumer.assign(last_records)
        newest: str | None = None
        pending = {record.partition for record in last_records}
        deadline = time.monotonic() + 60
        while pending and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            if message.partition() not in pending:
                continue
            pending.discard(message.partition())
            try:
                timestamp = json.loads(message.value())["meta"]["dt"]
            except (ValueError, KeyError, TypeError):
                continue
            if newest is None or timestamp > newest:
                newest = timestamp
        return newest
    finally:
        consumer.close()


class Bridge:
    """Reads the event stream and publishes every event to Kafka."""

    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "client.id": "wikistream-producer",
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 50,
                "delivery.timeout.ms": 120_000,
            }
        )
        self._running = True
        self._last_event_id: str | None = None
        self._delivered = 0
        self._malformed = 0
        self._stats_at = time.monotonic()
        self._stats_delivered = 0

    def stop(self, *_: object) -> None:
        LOG.info("Shutdown requested")
        self._running = False

    def run(self) -> None:
        since = newest_event_timestamp()
        LOG.info(
            "Publishing %s to %s on %s (%s)",
            STREAM_URL,
            TOPIC,
            BOOTSTRAP_SERVERS,
            f"replaying since {since}" if since else "starting from now",
        )
        while self._running:
            try:
                self._stream(since)
            except requests.RequestException as error:
                LOG.warning("Stream interrupted (%s); reconnecting", error)
            # After the first connection, Last-Event-ID is the resume point.
            if self._last_event_id:
                since = None
            if self._running:
                time.sleep(RECONNECT_DELAY_SECONDS)

        remaining = self._producer.flush(30)
        LOG.info(
            "Stopped: %d delivered, %d still queued", self._delivered, remaining
        )

    def _stream(self, since: str | None) -> None:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        params = {}
        if self._last_event_id:
            headers["Last-Event-ID"] = self._last_event_id
        elif since:
            params["since"] = since

        with requests.get(
            STREAM_URL,
            headers=headers,
            params=params,
            stream=True,
            timeout=HTTP_TIMEOUT_SECONDS,
        ) as response:
            response.raise_for_status()
            for event in sseclient.SSEClient(response).events():
                if not self._running:
                    return
                if event.event == "message" and event.data:
                    self._publish(event)
                self._housekeeping()

    def _publish(self, event: sseclient.Event) -> None:
        try:
            key = partition_key(json.loads(event.data))
        except (ValueError, AttributeError):
            self._malformed += 1
            return

        while True:
            try:
                # The payload is forwarded byte for byte: Kafka holds exactly
                # what Wikimedia emitted.
                self._producer.produce(
                    TOPIC,
                    key=key,
                    value=event.data.encode("utf-8"),
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._producer.poll(1)  # local queue full: wait for deliveries
        if event.id:
            self._last_event_id = event.id

    def _on_delivery(self, error: object, _message: Message) -> None:
        if error is not None:
            # Idempotent retries are exhausted: the event cannot be delivered.
            raise KafkaException(error)
        self._delivered += 1

    def _housekeeping(self) -> None:
        self._producer.poll(0)  # serve delivery callbacks
        now = time.monotonic()
        elapsed = now - self._stats_at
        if elapsed < STATS_INTERVAL_SECONDS:
            return
        HEARTBEAT_FILE.touch()
        LOG.info(
            "delivered=%d rate=%.1f/s malformed=%d",
            self._delivered,
            (self._delivered - self._stats_delivered) / elapsed,
            self._malformed,
        )
        self._stats_at = now
        self._stats_delivered = self._delivered


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    HEARTBEAT_FILE.touch()
    bridge = Bridge()
    signal.signal(signal.SIGTERM, bridge.stop)
    signal.signal(signal.SIGINT, bridge.stop)
    try:
        bridge.run()
    except KafkaException:
        LOG.exception("Unrecoverable Kafka error; exiting so the pod restarts")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
