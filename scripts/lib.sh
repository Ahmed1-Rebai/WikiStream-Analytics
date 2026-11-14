# shellcheck shell=bash
# Shared helpers for the operational scripts. Source it, do not run it.

CLUSTER="${CLUSTER:-wikistream}"
NAMESPACE="${NAMESPACE:-wikistream-ns}"
# shellcheck disable=SC2034  # read by the scripts that source this file
TOPIC="${KAFKA_TOPIC:-wikimedia-recentchange}"

kns() { kubectl --context "k3d-${CLUSTER}" --namespace "$NAMESPACE" "$@"; }

# Name of one Ready pod of the given app (pod/<name>), empty if none. Pods on
# the node named by EXCLUDE_NODE are skipped: when a node has just been
# powered off, Kubernetes still reports its pods as Ready for a while.
ready_pod() {
  kns get pods --selector "app.kubernetes.io/name=$1" \
    --output jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.spec.nodeName}{" pod/"}{.metadata.name}{"\n"}{end}' |
    awk -v excluded="${EXCLUDE_NODE:-}" '$1 != excluded {print $2; exit}'
}

# Runs one CQL statement at LOCAL_QUORUM on a Ready Cassandra node and prints
# the bare result rows.
cql() {
  local pod
  pod="$(ready_pod cassandra)"
  [ -n "$pod" ] || return 1
  kns exec "$pod" -- cqlsh --no-color --request-timeout=60 \
    -e "CONSISTENCY LOCAL_QUORUM; $1" 2>/dev/null |
    awk 'seen && NF && $0 !~ /^\(/ {gsub(/^ +| +$/, ""); print} /^-+/ {seen = 1}'
}

# Runs a Kafka CLI tool in a Ready broker pod, with a small heap so that it
# cannot push the broker's container over its memory limit.
kafka_cli() {
  local pod tool="$1"
  shift
  pod="$(ready_pod kafka)"
  [ -n "$pod" ] || return 1
  kns exec "$pod" -- env KAFKA_HEAP_OPTS=-Xmx128m "/opt/kafka/bin/$tool" \
    --bootstrap-server localhost:9092 "$@" 2>/dev/null
}

# Elasticsearch REST calls, made from inside a Ready Elasticsearch pod.
es_get() {
  local pod
  pod="$(ready_pod elasticsearch)"
  [ -n "$pod" ] || return 1
  kns exec "$pod" -- curl --silent --max-time 15 "http://localhost:9200/$1" 2>/dev/null
}

es_post() {
  local pod
  pod="$(ready_pod elasticsearch)"
  [ -n "$pod" ] || return 1
  kns exec "$pod" -- curl --silent --max-time 15 "http://localhost:9200/$1" \
    --header 'Content-Type: application/json' --data "$2" 2>/dev/null
}

# Extracts the first integer value of a JSON key from stdin, e.g. `json_int count`.
json_int() { grep -oE "\"$1\" *: *[0-9]+" | head -n 1 | grep -oE '[0-9]+$'; }

bold()  { printf '\033[1m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
red()   { printf '\033[31m%s\033[0m\n' "$*"; }
