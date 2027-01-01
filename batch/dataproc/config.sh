# shellcheck shell=bash
: "${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}"
export PROJECT_ID
export REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-gs://${PROJECT_ID}-otto}"
IMAGE="${IMAGE:-3.0-debian13}"
MAX_IDLE="${MAX_IDLE:-20m}"
MAX_AGE="${MAX_AGE:-4h}"
DISK_TYPE="${DISK_TYPE:-pd-balanced}"
MASTER_TYPE="${MASTER_TYPE:-e2-standard-2}"
MASTER_DISK="${MASTER_DISK:-30GB}"
WORKER_DISK="${WORKER_DISK:-40GB}"
SINGLE_TYPE="${SINGLE_TYPE:-e2-standard-4}"
SINGLE_DISK="${SINGLE_DISK:-80GB}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS="$(dirname "$HERE")"
PY="${PY:-$HOME/miniconda3/bin/python3}"
LOCAL_RUNS="$("$PY" "$SCRIPTS/paths.py" --local)"
result_file() { "$PY" "$SCRIPTS/paths.py" "$1"; }
EVENT_PROPS="spark.eventLog.enabled=true,spark.eventLog.dir=${BUCKET}/eventlogs,spark.eventLog.compress=false,spark.eventLog.rolling.enabled=false,spark.eventLog.logStageExecutorMetrics=true,spark.executor.processTreeMetrics.enabled=true"

# Komutu yazdirir; sadece CONFIRM=yes ise calistirir.
run() {
  printf '+ '; printf '%q ' "$@"; printf '\n'
  if [ "${CONFIRM:-no}" = "yes" ]; then "$@"; else echo "  (dry-run: calistirmak icin CONFIRM=yes)"; fi
}
