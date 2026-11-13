#!/bin/sh
# Declares the pipeline's topics. --if-not-exists makes the job re-runnable.
set -eu

bootstrap="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
topics=/opt/kafka/bin/kafka-topics.sh

echo "Waiting for Kafka at $bootstrap ..."
until "$topics" --bootstrap-server "$bootstrap" --list >/dev/null 2>&1; do
  sleep 5
done

# Raw Wikimedia recent-change events, keyed by wiki. Six partitions leave room
# to scale the Spark executors; three replicas with min.insync.replicas=2
# tolerate the loss of one broker without losing an acknowledged event.
"$topics" --bootstrap-server "$bootstrap" --create --if-not-exists \
  --topic wikimedia-recentchange \
  --partitions 6 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config compression.type=producer

"$topics" --bootstrap-server "$bootstrap" --describe --topic wikimedia-recentchange
