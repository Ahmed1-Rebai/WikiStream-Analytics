#!/bin/sh
# Derives the per-pod settings from the StatefulSet identity, formats the
# storage directory on first boot, then starts the broker.
set -eu

ordinal="${HOSTNAME##*-}"
config=/tmp/server.properties

cp /opt/wikistream/server.properties "$config"
cat >> "$config" <<PROPERTIES

node.id=${ordinal}
broker.rack=${ZONE}
advertised.listeners=CLIENT://${HOSTNAME}.kafka-headless.${POD_NAMESPACE}.svc.cluster.local:9092
PROPERTIES

/opt/kafka/bin/kafka-storage.sh format --ignore-formatted \
  --cluster-id "$KAFKA_CLUSTER_ID" --config "$config"

exec /opt/kafka/bin/kafka-server-start.sh "$config"
