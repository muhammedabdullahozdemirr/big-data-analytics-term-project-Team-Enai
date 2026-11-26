#!/bin/bash
# Event log'u ve node bellek/disk orneklerini bucket'tan indirir, ayristirir ve results/<etiket>.json icine ekler. Kullanim: ./fetch_eventlog.sh <etiket>
set -euo pipefail; source "$(dirname "$0")/config.sh"
export CLOUDSDK_STORAGE_CHECK_HASHES=never
LABEL="$1"; mkdir -p "$RESULTS/eventlogs" "$RESULTS/mem"
APP=$("$PY" -c "import json,sys; print(json.load(open(sys.argv[1]))['app_id'])" "$RESULTS/$LABEL.json")
CL=$("$PY" -c "import json,sys; print(json.load(open(sys.argv[1]))['cluster']['name'])" "$RESULTS/$LABEL.json")
for OBJ in $(gcloud storage ls "$BUCKET/eventlogs/${APP}*" | grep -v inprogress); do
  LOG="$RESULTS/eventlogs/$(basename "$OBJ")"; gcloud storage cat "$OBJ" > "$LOG"
done
"$PY" "$SCRIPTS/parse_eventlog.py" "$LOG" "$RESULTS/$LABEL.json"
sleep "${MEM_WAIT:-35}"
for OBJ in $(gcloud storage ls "$BUCKET/mem/${CL}-*.csv"); do
  for TRY in 1 2 3 4; do gcloud storage cat "$OBJ" > "$RESULTS/mem/$(basename "$OBJ").tmp" && break; sleep 5; [ "$TRY" = 4 ] && exit 1; done
  mv "$RESULTS/mem/$(basename "$OBJ").tmp" "$RESULTS/mem/$(basename "$OBJ")"
done
"$PY" "$SCRIPTS/parse_mem.py" "$RESULTS/$LABEL.json" "$RESULTS/mem" "${CL}-"
