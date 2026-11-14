# Shared helpers for the operational scripts. Source it, do not run it.

CLUSTER="${CLUSTER:-wikistream}"
NAMESPACE="${NAMESPACE:-wikistream-ns}"
TOPIC="${KAFKA_TOPIC:-wikimedia-recentchange}"
ES_URL="${ES_URL:-http://localhost:9200}"

kns() { kubectl --context "k3d-${CLUSTER}" --namespace "$NAMESPACE" "$@"; }

# Name of one Ready pod of the given app (pod/<name>), empty if none.
ready_pod() {
  kns get pods --selector "app.kubernetes.io/name=$1" \
    --output jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{"pod/"}{.metadata.name}{"\n"}{end}' |
    head -n 1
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

es_get() { curl --silent --show-error --max-time 20 "$ES_URL/$1"; }

es_post() {
  curl --silent --show-error --max-time 20 "$ES_URL/$1" \
    --header 'Content-Type: application/json' --data "$2"
}

# Extracts the first integer value of a JSON key from stdin, e.g. `json_int count`.
json_int() { grep -oE "\"$1\" *: *[0-9]+" | head -n 1 | grep -oE '[0-9]+$'; }

bold()  { printf '\033[1m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
red()   { printf '\033[31m%s\033[0m\n' "$*"; }
