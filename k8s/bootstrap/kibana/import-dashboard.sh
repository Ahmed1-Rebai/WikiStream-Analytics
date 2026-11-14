#!/bin/sh
# Imports the WikiStream dashboard and makes it Kibana's landing page.
# Re-running overwrites the saved objects with the versions in Git.
set -eu

kibana="${KIBANA_URL:-http://kibana:5601}"

echo "Waiting for Kibana at $kibana ..."
until curl --silent --fail "$kibana/api/status" >/dev/null; do
  sleep 5
done

curl --silent --show-error --fail-with-body \
  --request POST "$kibana/api/saved_objects/_import?overwrite=true" \
  --header 'kbn-xsrf: true' \
  --form file=@/dashboard/dashboard.ndjson
echo

curl --silent --show-error --fail-with-body \
  --request POST "$kibana/api/kibana/settings" \
  --header 'kbn-xsrf: true' \
  --header 'Content-Type: application/json' \
  --data '{"changes":{"defaultRoute":"/app/dashboards#/view/wikistream-overview"}}' >/dev/null
echo "Dashboard imported: $kibana/app/dashboards#/view/wikistream-overview"
