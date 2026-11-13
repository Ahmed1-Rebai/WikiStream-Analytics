"""Forward Wikimedia EventStreams recent-change events to Kafka."""

import json
import logging
import os
import time

import requests
import sseclient
from kafka import KafkaProducer
from kafka.errors import KafkaError


LOG = logging.getLogger("wikistream.producer")
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.getenv("KAFKA_TOPIC", "wikimedia-recentchange")
USER_AGENT = os.getenv(
    "WIKIMEDIA_USER_AGENT",
    "WikiStreamAnalytics/1.0 (educational project)",
)


def create_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                acks="all",
                retries=10,
                enable_idempotence=True,
                max_in_flight_requests_per_connection=1,
            )
            producer.partitions_for(TOPIC)  # block until broker/topic metadata is available
            LOG.info("Connected to Kafka at %s; publishing to %s", BOOTSTRAP_SERVERS, TOPIC)
            return producer
        except Exception:
            LOG.exception("Kafka is not ready; retrying in 5 seconds")
            time.sleep(5)


def stream_wikimedia() -> None:
    producer = create_producer()
    headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}

    while True:
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 90)) as response:
                response.raise_for_status()
                client = sseclient.SSEClient(response)
                for event in client.events():
                    if event.event not in ("message", "recentchange") or not event.data:
                        continue
                    try:
                        payload = json.loads(event.data)
                    except json.JSONDecodeError:
                        LOG.warning("Skipping malformed JSON event")
                        continue
                    try:
                        producer.send(TOPIC, payload).get(timeout=30)
                    except KafkaError:
                        LOG.exception("Kafka publish failed; reconnecting to the stream")
                        raise
                    LOG.info("Published %s: %s", payload.get("wiki", "?"), payload.get("title", "?"))
        except (requests.RequestException, KafkaError, OSError):
            LOG.exception("Stream interrupted; reconnecting in 5 seconds")
            time.sleep(5)
        except Exception:
            LOG.exception("Unexpected stream error; reconnecting in 5 seconds")
            time.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stream_wikimedia()
