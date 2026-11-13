#!/bin/sh
# Installs the retention policy and the index template. Both calls are PUTs,
# hence idempotent.
set -eu

es="${ELASTICSEARCH_URL:-http://elasticsearch:9200}"

put() {
  curl --silent --show-error --fail-with-body \
    --request PUT "$es/$1" \
    --header 'Content-Type: application/json' \
    --data-binary "@$2"
  echo
}

echo "Waiting for Elasticsearch at $es ..."
until curl --silent --fail "$es/_cluster/health?wait_for_status=yellow&timeout=10s" >/dev/null; do
  sleep 5
done

put _ilm/policy/wikimedia-events-retention /setup/retention-policy.json
put _index_template/wikimedia-events /setup/index-template.json
echo "Elasticsearch is ready for wikimedia-events-* indices."
