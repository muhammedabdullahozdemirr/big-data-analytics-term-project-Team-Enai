#!/bin/bash
# Usage: CONFIRM=yes ./delete_cluster.sh <name>
set -euo pipefail; source "$(dirname "$0")/config.sh"
run gcloud dataproc clusters delete "$1" --project "$PROJECT_ID" --region "$REGION" --quiet
