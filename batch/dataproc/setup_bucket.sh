#!/bin/bash
# Creates the bucket and uploads train.parquet and the job code. Usage: CONFIRM=yes ./setup_bucket.sh [data|code|all]
set -euo pipefail; source "$(dirname "$0")/config.sh"
WHAT="${1:-all}"
if [ "$WHAT" = all ]; then
  run gcloud storage buckets create "$BUCKET" --project "$PROJECT_ID" --location "$REGION" --uniform-bucket-level-access
  echo keep > /tmp/.keep; run gcloud storage cp /tmp/.keep "$BUCKET/eventlogs/.keep"
fi
if [ "$WHAT" = all ] || [ "$WHAT" = data ]; then
  run gcloud storage cp "$HOME/data/otto/train.parquet" "$BUCKET/data/train.parquet"
fi
run gcloud storage cp "$SCRIPTS/covis_job.py" "$BUCKET/code/covis_job.py"
sed "s|__BUCKET__|$BUCKET|" "$HERE/memsample.sh.tmpl" > /tmp/memsample.sh
run gcloud storage cp /tmp/memsample.sh "$BUCKET/code/memsample.sh"
