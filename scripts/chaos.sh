#!/usr/bin/env bash
# Resilience test: break something while the stream is flowing, then prove
# that the platform healed itself and that no event was lost or duplicated.
#
#   scripts/chaos.sh cassandra       kill one Cassandra node
#   scripts/chaos.sh kafka           kill one Kafka broker
#   scripts/chaos.sh elasticsearch   kill one Elasticsearch node
#   scripts/chaos.sh spark           kill the Spark driver (checkpoint recovery)
#   scripts/chaos.sh producer        kill the producer (stream replay)
#   scripts/chaos.sh zone            power off a whole worker node: one replica
#                                    of every store disappears at once
#
# Each run: 1. checks the pipeline is healthy, 2. injects the failure,
# 3. samples how fresh the data in both sinks stays, 4. waits for the
# platform to heal, 5. audits the minute of the failure with reconcile.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/lib.sh
source scripts/lib.sh

SCENARIO="${1:-}"
OBSERVE_SECONDS="${OBSERVE_SECONDS:-90}"
ZONE_NODE="${ZONE_NODE:-k3d-${CLUSTER}-agent-1}"
FRESH_SECONDS=30          # a sink is "live" when its newest event is younger than this
PROBE_WIKI="${PROBE_WIKI:-commonswiki}"   # busiest wiki: several events per second

# --- Freshness probes: age, in seconds, of the newest event in each sink. ---
age_of() { # ISO-8601 or "YYYY-MM-DD HH:MM:SS.mmm+0000" timestamp -> seconds ago
  local moment
  moment="$(date -u -d "$1" +%s 2>/dev/null)" || { echo '?'; return; }
  echo $(( $(date -u +%s) - moment ))
}

cassandra_age() {
  local now hour newest
  now="$(date -u +%s)"
  # Newest row of the current hourly partition (previous one right after the hour).
  for hour in "$(date -u -d "@${now}" +%Y-%m-%dT%H:00:00Z)" "$(date -u -d "@$((now - 3600))" +%Y-%m-%dT%H:00:00Z)"; do
    newest="$(cql "SELECT event_time FROM wikistream.wikimedia_events
                   WHERE wiki = '${PROBE_WIKI}' AND event_hour = '${hour}' LIMIT 1;" || true)"
    [ -n "$newest" ] && { age_of "$newest"; return; }
  done
  echo '?'
}

elasticsearch_age() {
  local newest
  newest="$(es_post 'wikimedia-events-*/_search?size=0' \
    '{"aggs":{"newest":{"max":{"field":"event_time"}}}}' |
    grep -oE '"value_as_string" *: *"[^"]+"' | cut -d'"' -f4 || true)"
  [ -n "$newest" ] && age_of "$newest" || echo '?'
}

is_fresh() { [[ "$1" =~ ^[0-9]+$ ]] && (( $1 <= FRESH_SECONDS )); }

wait_until_fresh() { # waits up to $1 seconds for both sinks to be live again
  local deadline=$(( $(date +%s) + $1 )) cassandra elasticsearch
  while (( $(date +%s) < deadline )); do
    cassandra="$(cassandra_age)"; elasticsearch="$(elasticsearch_age)"
    if is_fresh "$cassandra" && is_fresh "$elasticsearch"; then
      echo "  sinks are live: Cassandra ${cassandra}s, Elasticsearch ${elasticsearch}s behind"
      return 0
    fi
    sleep 5
  done
  echo "  sinks are stale: Cassandra ${cassandra}s, Elasticsearch ${elasticsearch}s behind"
  return 1
}

# --- Health of the stores once the dust has settled. ---
stores_are_healthy() {
  local up under_replicated colour
  up="$(kns exec "$(ready_pod cassandra)" -- nodetool status 2>/dev/null | grep -c '^UN' || true)"
  under_replicated="$(kafka_cli kafka-topics.sh --describe --under-replicated-partitions | grep -c Partition || true)"
  colour="$(es_get '_cluster/health' | grep -oE '"status":"[a-z]+"' | cut -d'"' -f4)"
  echo "  Cassandra nodes up: ${up}/3 | Kafka under-replicated partitions: ${under_replicated} | Elasticsearch: ${colour}"
  [ "$up" = 3 ] && [ "$under_replicated" = 0 ] && [ "$colour" = green ]
}

wait_until_healthy() {
  local deadline=$(( $(date +%s) + $1 ))
  until stores_are_healthy >/dev/null 2>&1; do
    (( $(date +%s) < deadline )) || { stores_are_healthy; return 1; }
    sleep 10
  done
  stores_are_healthy
}

# --- Failure injection. ---
inject() {
  case "$SCENARIO" in
    cassandra)     kns delete pod cassandra-1 --wait=false ;;
    kafka)         kns delete pod kafka-1 --wait=false ;;
    elasticsearch) kns delete pod elasticsearch-1 --wait=false ;;
    spark)         kns delete pod spark-driver-0 --wait=false ;;
    producer)      kns delete pod --selector app.kubernetes.io/name=producer --wait=false ;;
    zone)          docker stop "$ZONE_NODE" >/dev/null && echo "node ${ZONE_NODE} powered off"
                   EXCLUDE_NODE="$ZONE_NODE" ;;  # probe the survivors, not the dead node
  esac
}

heal() { # only the zone scenario needs a hand: Kubernetes heals the others
  if [ "$SCENARIO" = zone ]; then
    docker start "$ZONE_NODE" >/dev/null && echo "  node ${ZONE_NODE} powered on"
    EXCLUDE_NODE=""
    kubectl --context "k3d-${CLUSTER}" wait node "$ZONE_NODE" --for=condition=Ready --timeout=180s >/dev/null
  fi
  # Deleted pods are recreated under the same name: wait for every workload.
  kns rollout status statefulset/cassandra statefulset/kafka statefulset/elasticsearch \
    statefulset/spark-driver deployment/producer --timeout=10m >/dev/null
}

case "$SCENARIO" in
  cassandra|kafka|elasticsearch|spark|producer|zone) ;;
  *) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac

bold "1. Baseline"
wait_until_fresh 60 || { red "The pipeline is not live; fix that before testing its resilience."; exit 1; }
stores_are_healthy || { red "The stores are not healthy; fix that first."; exit 1; }

bold "2. Failure: ${SCENARIO}"
failure_minute="$(date -u +%Y-%m-%dT%H:%M)"
failed_at="$(date +%s)"
inject

bold "3. Data freshness during the failure (seconds behind live)"
printf '  %6s %10s %14s\n' elapsed cassandra elasticsearch
worst_cassandra=0; worst_elasticsearch=0
while (( $(date +%s) - failed_at < OBSERVE_SECONDS )); do
  cassandra="$(cassandra_age)"; elasticsearch="$(elasticsearch_age)"
  printf '  %5ss %10s %14s\n' "$(( $(date +%s) - failed_at ))" "$cassandra" "$elasticsearch"
  [[ "$cassandra" =~ ^[0-9]+$ ]] && (( cassandra > worst_cassandra )) && worst_cassandra="$cassandra"
  [[ "$elasticsearch" =~ ^[0-9]+$ ]] && (( elasticsearch > worst_elasticsearch )) && worst_elasticsearch="$elasticsearch"
  sleep 5
done

bold "4. Healing"
heal
echo "  every workload is Ready again $(( $(date +%s) - failed_at ))s after the failure"
verdict=0
wait_until_fresh 180 || verdict=1
wait_until_healthy 600 || verdict=1

bold "5. Exactly-once audit of the minute of the failure"
# The audited minute must be closed and fully processed.
while (( $(date -u +%s) - $(date -u -d "${failure_minute}:00Z" +%s) < 150 )); do sleep 5; done
scripts/reconcile.sh "$failure_minute" || verdict=1

echo
echo "Worst staleness during the test: Cassandra ${worst_cassandra}s, Elasticsearch ${worst_elasticsearch}s"
if (( verdict == 0 )); then
  green "PASS — '${SCENARIO}' failure survived: platform healed, sinks live, no event lost or duplicated."
else
  red "FAIL — see above."
fi
exit "$verdict"
