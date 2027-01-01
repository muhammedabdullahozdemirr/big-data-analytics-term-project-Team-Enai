#!/bin/bash
# Read-only: are any clusters, VMs or disks still open?
set -euo pipefail; source "$(dirname "$0")/config.sh"
echo "== Dataproc cluster'lari ($REGION)"; gcloud dataproc clusters list --project "$PROJECT_ID" --region "$REGION"
echo "== Compute Engine VM'leri";          gcloud compute instances list --project "$PROJECT_ID"
echo "== Diskler";                         gcloud compute disks list --project "$PROJECT_ID"
