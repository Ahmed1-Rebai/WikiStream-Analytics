#!/usr/bin/env bash
# Exports the WikiStream dashboard (and everything it references) from the
# running Kibana into the file the bootstrap job imports.
#
# Workflow: edit the dashboard in Kibana, run `make dashboard-export`, commit.
set -euo pipefail

KIBANA_URL="${KIBANA_URL:-http://localhost:5601}"
OUTPUT="${1:-k8s/bootstrap/kibana/dashboard.ndjson}"

curl --silent --show-error --fail \
  --request POST "$KIBANA_URL/api/saved_objects/_export" \
  --header 'kbn-xsrf: true' \
  --header 'Content-Type: application/json' \
  --data '{"objects":[{"type":"dashboard","id":"wikistream-overview"}],"includeReferencesDeep":true,"excludeExportDetails":true}' |
  python3 -c '
import json, sys

# Drop the fields Kibana rewrites on every save so that the file only changes
# when the dashboard does, and keep a stable order.
VOLATILE = ("created_at", "updated_at", "version", "created_by", "updated_by", "sort")
objects = [json.loads(line) for line in sys.stdin if line.strip()]
for saved_object in objects:
    for field in VOLATILE:
        saved_object.pop(field, None)
objects.sort(key=lambda saved_object: (saved_object["type"], saved_object["id"]))
for saved_object in objects:
    print(json.dumps(saved_object, ensure_ascii=False, sort_keys=True))
' > "$OUTPUT"

echo "Exported $(wc -l < "$OUTPUT") saved objects to $OUTPUT"
