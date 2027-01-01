#!/bin/bash
# Kullanim: CONFIRM=yes ./submit_job.sh <cluster> <etiket> [covis_job.py argumanlari...]
# Ornek:    CONFIRM=yes ./submit_job.sh otto-w3 e1_w3_e2std_p25_r1 --pct 25 --shuffle-partitions 64
set -euo pipefail; source "$(dirname "$0")/config.sh"
CLUSTER="$1"; LABEL="$2"; shift 2
RJ="$(result_file "$LABEL.json")"; mkdir -p "$LOCAL_RUNS/raw" "$(dirname "$RJ")"
PROPS="$EVENT_PROPS${EXTRA_PROPS:+,$EXTRA_PROPS}"
CMD=(gcloud dataproc jobs submit pyspark "$BUCKET/code/${JOB_FILE:-covis_job.py}" --project "$PROJECT_ID" --region "$REGION" --cluster "$CLUSTER"
     --properties "$PROPS" -- --data "${DATA_PATH:-$BUCKET/data/train.parquet}" --out "hdfs:///tmp/covis/$LABEL" --label "$LABEL" --cleanup "$@")
printf '+ '; printf '%q ' "${CMD[@]}"; printf '\n'
[ "${CONFIRM:-no}" = "yes" ] || { echo "  (dry-run: calistirmak icin CONFIRM=yes)"; exit 0; }
T0=$(date +%s)
"${CMD[@]}" 2>&1 | tee "$LOCAL_RUNS/raw/$LABEL.log"
T1=$(date +%s)
PROJECT_ID="$PROJECT_ID" REGION="$REGION" CLUSTER="$CLUSTER" LABEL="$LABEL" SUBMIT_WALL=$((T1 - T0)) "$PY" - "$LOCAL_RUNS/raw/$LABEL.log" "$RJ" <<'PYEOF'
import json, os, subprocess, sys
line = [l for l in open(sys.argv[1]) if l.startswith("RESULT_JSON ")]
if not line: sys.exit(f"RESULT_JSON bulunamadi: {sys.argv[1]}")
r = json.loads(line[-1][len("RESULT_JSON "):])
d = subprocess.run(["gcloud", "dataproc", "clusters", "describe", os.environ["CLUSTER"], "--project", os.environ["PROJECT_ID"], "--region", os.environ["REGION"], "--format", "json"], capture_output=True, text=True)
c = json.loads(d.stdout).get("config", {}) if d.returncode == 0 else {}
g = lambda k: (c.get(k) or {})
r["cluster"] = {"name": os.environ["CLUSTER"], "image": g("softwareConfig").get("imageVersion"),
                "master_type": g("masterConfig").get("machineTypeUri", "").split("/")[-1], "master_disk_gb": (g("masterConfig").get("diskConfig") or {}).get("bootDiskSizeGb"),
                "num_workers": g("workerConfig").get("numInstances", 0), "worker_type": g("workerConfig").get("machineTypeUri", "").split("/")[-1],
                "worker_disk_gb": (g("workerConfig").get("diskConfig") or {}).get("bootDiskSizeGb")}
r["submit_wall_s"] = int(os.environ["SUBMIT_WALL"])
json.dump(r, open(sys.argv[2], "w"), indent=1)
print("yazildi:", sys.argv[2], r["timings"])
PYEOF
