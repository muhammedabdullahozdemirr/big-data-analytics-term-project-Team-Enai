#!/bin/bash
# Downloads the event log and the node memory/disk samples from the bucket, parses them and adds them to the run's result JSON. Usage: ./fetch_eventlog.sh <label>
set -euo pipefail; source "$(dirname "$0")/config.sh"
export CLOUDSDK_STORAGE_CHECK_HASHES=never
LABEL="$1"; MEM="$LOCAL_RUNS/mem/$LABEL"; mkdir -p "$LOCAL_RUNS/eventlogs" "$MEM"; RJ="$(result_file "$LABEL.json")"
APP=$("$PY" -c "import json,sys; print(json.load(open(sys.argv[1]))['app_id'])" "$RJ")
CL=$("$PY" -c "import json,sys; print(json.load(open(sys.argv[1]))['cluster']['name'])" "$RJ")
for OBJ in $(gcloud storage ls "$BUCKET/eventlogs/${APP}*" | grep -v inprogress); do
  LOG="$LOCAL_RUNS/eventlogs/$(basename "$OBJ")"; gcloud storage cat "$OBJ" > "$LOG"
done
"$PY" "$SCRIPTS/parse_eventlog.py" "$LOG" "$RJ"
sleep "${MEM_WAIT:-35}"
for OBJ in $(gcloud storage ls "$BUCKET/mem/${CL}-*.csv"); do
  for TRY in 1 2 3 4; do gcloud storage cat "$OBJ" > "$MEM/$(basename "$OBJ").tmp" && break; sleep 5; [ "$TRY" = 4 ] && exit 1; done
  mv "$MEM/$(basename "$OBJ").tmp" "$MEM/$(basename "$OBJ")"
done
"$PY" "$SCRIPTS/parse_mem.py" "$RJ" "$MEM" "${CL}-"
