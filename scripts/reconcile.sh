#!/usr/bin/env bash
# Exactly-once audit: source versus sinks, for one closed minute.
#
# For each audited wiki it compares
#   - the events Kafka holds for that minute (records, and distinct event ids:
#     the difference is what the producer replayed after a reconnection),
#   - the rows Cassandra stored (must equal the distinct events),
#   - the documents Elasticsearch indexed (must equal the distinct non-minor
#     events, since minor edits are kept out of the search index).
#
# Equality means nothing was lost and nothing was stored twice.
#
#   scripts/reconcile.sh                      # the minute that ended 3 minutes ago
#   scripts/reconcile.sh 2026-11-14T00:31     # a given minute (UTC)
#   WIKIS="frwiki dewiki" scripts/reconcile.sh
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=scripts/lib.sh
source scripts/lib.sh

WIKIS="${WIKIS:-commonswiki wikidatawiki enwiki}"

if [ $# -ge 1 ]; then
  window_start="$(date -u -d "${1}:00Z" +%s)"
else
  window_start=$(( ($(date -u +%s) / 60 - 3) * 60 ))
fi
minute="$(date -u -d "@${window_start}" +%Y-%m-%dT%H:%M)"
hour="$(date -u -d "@${window_start}" +%Y-%m-%dT%H:00:00Z)"
from="${minute}:00Z"
to="$(date -u -d "@$((window_start + 60))" +%Y-%m-%dT%H:%M:00Z)"

if (( $(date -u +%s) - window_start < 120 )); then
  echo "The minute ${minute} is too recent: wait until it is at least 2 minutes old." >&2
  exit 2
fi

# --- Source: every Kafka record produced since one minute before the window.
# Events are produced after they happen, so none of that minute can be older.
events="$(mktemp)"
trap 'rm -f "$events"' EXIT

since_ms=$(( (window_start - 60) * 1000 ))
start_offsets="$(kafka_cli kafka-get-offsets.sh --topic "$TOPIC" --time "$since_ms")"
end_offsets="$(kafka_cli kafka-get-offsets.sh --topic "$TOPIC" --time -1)"

for start in $start_offsets; do
  partition="$(cut -d: -f2 <<<"$start")"
  first="$(cut -d: -f3 <<<"$start")"
  last="$(grep "^${TOPIC}:${partition}:" <<<"$end_offsets" | cut -d: -f3)"
  [ -n "$first" ] && [ -n "$last" ] && (( last > first )) || continue
  kafka_cli kafka-console-consumer.sh --topic "$TOPIC" --partition "$partition" \
    --offset "$first" --max-messages "$((last - first))" --timeout-ms 30000
done | grep -F "\"dt\":\"${minute}:" | grep -vF '"domain":"canary"' > "$events" || true

distinct_ids() { grep -oE ',"id":"[0-9a-f-]{36}"' | sort -u | wc -l; }

# --- Compare with the sinks, wiki by wiki.
bold "Reconciliation for ${minute} UTC"
printf '%-14s %8s %9s %10s   %9s %14s   %s\n' \
  wiki records distinct cassandra non-minor elasticsearch verdict
status=0
for wiki in $WIKIS; do
  of_wiki="$(grep -F "\"wiki\":\"${wiki}\"" "$events" || true)"
  records="$(grep -c . <<<"$of_wiki" || true)"
  distinct="$(distinct_ids <<<"$of_wiki")"
  non_minor="$(grep -vF '"minor":true' <<<"$of_wiki" | distinct_ids)"

  stored="$(cql "SELECT count(*) FROM wikistream.wikimedia_events
                 WHERE wiki = '${wiki}' AND event_hour = '${hour}'
                 AND event_time >= '${from}' AND event_time < '${to}';")"
  indexed="$(es_post 'wikimedia-events-*/_count' "{\"query\":{\"bool\":{\"filter\":[
               {\"term\":{\"wiki\":\"${wiki}\"}},
               {\"range\":{\"event_time\":{\"gte\":\"${from}\",\"lt\":\"${to}\"}}}]}}}" | json_int count)"

  if [ "$distinct" = "$stored" ] && [ "$non_minor" = "$indexed" ]; then
    verdict="$(green 'exactly once')"
  else
    verdict="$(red MISMATCH)"
    status=1
  fi
  printf '%-14s %8s %9s %10s   %9s %14s   %s\n' \
    "$wiki" "$records" "$distinct" "${stored:-?}" "$non_minor" "${indexed:-?}" "$verdict"
done
exit "$status"
