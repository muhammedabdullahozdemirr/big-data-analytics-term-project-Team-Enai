#!/bin/bash
# Downloads the cluster's YARN NodeManager and Dataproc oom-killer logs from Cloud Logging and copies them to the bucket. Usage: ./export_yarn_logs.sh <cluster> [days]
set -euo pipefail; source "$(dirname "$0")/config.sh"
CL="$1"; DAYS="${2:-2}"; OUT="$LOCAL_RUNS/yarn_logs"; mkdir -p "$OUT"
for LOG in hadoop-yarn-nodemanager google.dataproc.oom-killer; do
  gcloud logging read "resource.type=\"cloud_dataproc_cluster\" AND resource.labels.cluster_name=\"$CL\" AND logName=\"projects/$PROJECT_ID/logs/$LOG\"" \
    --project "$PROJECT_ID" --freshness="${DAYS}d" --limit 200000 --format=json | gzip > "$OUT/${CL}_${LOG}.json.gz"
  gcloud storage cp -q "$OUT/${CL}_${LOG}.json.gz" "$BUCKET/yarnlogs/${CL}_${LOG}.json.gz"
done
ls -l "$OUT"/${CL}_*
