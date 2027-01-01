#!/bin/bash
# Cleanup after a stop or at the end: lists clusters, VMs and disks in any state; deletes what is left and verifies.
set -uo pipefail; P="${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}"; R=us-central1
echo "== $(date '+%F %T') sweep"
for C in $(gcloud dataproc clusters list --project $P --region $R --format="value(clusterName)" 2>/dev/null); do
  echo "cluster bulundu: $C ($(gcloud dataproc clusters describe $C --project $P --region $R --format='value(status.state)' 2>/dev/null)) -> siliniyor"
  gcloud dataproc clusters delete "$C" --project $P --region $R --quiet 2>&1 | tail -1
done
gcloud compute instances list --project $P --format="value(name,zone.basename())" 2>/dev/null | while read -r N Z; do
  [ -n "$N" ] && { echo "VM bulundu: $N -> siliniyor"; gcloud compute instances delete "$N" --zone "$Z" --project $P --quiet 2>&1 | tail -1; }
done
gcloud compute disks list --project $P --format="value(name,zone.basename())" 2>/dev/null | while read -r N Z; do
  [ -n "$N" ] && { echo "disk bulundu: $N -> siliniyor"; gcloud compute disks delete "$N" --zone "$Z" --project $P --quiet 2>&1 | tail -1; }
done
echo "-- dogrulama"
echo "cluster: $(gcloud dataproc clusters list --project $P --region $R --format='value(clusterName,status.state)' 2>/dev/null | wc -l | tr -d ' ')"
echo "vm: $(gcloud compute instances list --project $P --format='value(name)' 2>/dev/null | wc -l | tr -d ' ')"
echo "disk: $(gcloud compute disks list --project $P --format='value(name)' 2>/dev/null | wc -l | tr -d ' ')"
