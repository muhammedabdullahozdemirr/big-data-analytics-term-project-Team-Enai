#!/bin/bash
# Kullanim: CONFIRM=yes ./delete_cluster.sh <ad>
set -euo pipefail; source "$(dirname "$0")/config.sh"
run gcloud dataproc clusters delete "$1" --project "$PROJECT_ID" --region "$REGION" --quiet
