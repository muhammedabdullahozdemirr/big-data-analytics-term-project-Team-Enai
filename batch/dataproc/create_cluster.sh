#!/bin/bash
# Usage: CONFIRM=yes ./create_cluster.sh <name> single [type]       (single node, default e2-standard-4)
#        CONFIRM=yes ./create_cluster.sh <name> w<N> [worker type] (e2-standard-2 master + N workers)
set -euo pipefail; source "$(dirname "$0")/config.sh"
NAME="$1"; KIND="$2"; TYPE="${3:-}"
COMMON=(gcloud dataproc clusters create "$NAME" --project "$PROJECT_ID" --region "$REGION" --image-version "$IMAGE"
        --bucket "${BUCKET#gs://}" --temp-bucket "${BUCKET#gs://}" --delete-max-idle "$MAX_IDLE" --delete-max-age "$MAX_AGE" --master-boot-disk-type "$DISK_TYPE"
        --initialization-actions "$BUCKET/code/memsample.sh")
case "$KIND" in
  single) run "${COMMON[@]}" --single-node --master-machine-type "${TYPE:-$SINGLE_TYPE}" --master-boot-disk-size "$SINGLE_DISK" ${MIN_CPU_PLATFORM:+--master-min-cpu-platform "$MIN_CPU_PLATFORM"} ;;
  w[1-9]) run "${COMMON[@]}" --num-workers "${KIND#w}" --master-machine-type "$MASTER_TYPE" --master-boot-disk-size "$MASTER_DISK" \
              --worker-machine-type "${TYPE:-e2-standard-2}" --worker-boot-disk-size "$WORKER_DISK" --worker-boot-disk-type "$DISK_TYPE" ${MIN_CPU_PLATFORM:+--worker-min-cpu-platform "$MIN_CPU_PLATFORM"} ;;
  *) echo "bilinmeyen tur: $KIND"; exit 1 ;;
esac
