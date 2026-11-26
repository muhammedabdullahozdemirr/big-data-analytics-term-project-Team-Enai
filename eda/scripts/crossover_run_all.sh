#!/bin/zsh
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
EDA="$HOME/Desktop/big data analtyics/term project/eda"; P="$EDA/pilots"; D=$HOME/data/otto/pilot_out; PY=$HOME/miniconda3/bin/python3
mkdir -p $D/xo; cd $HOME/data/otto
log() { echo "$(date +%H:%M:%S) $*"; }
for p in 1 5 10; do $PY "$EDA/scripts/pandas_covis.py" train.parquet $p "$P/xo_pandas_${p}pct.json" > "$P/logs_xo_pandas_${p}pct.log" 2>&1; log "pandas $p% done: $(tail -c 300 "$P/logs_xo_pandas_${p}pct.log" | tr -d '\n' | cut -c1-200)"; done
for p in 1 25 50; do NOSORT=1 $PY "$EDA/scripts/03_covis.py" train.parquet $p "$P/xo_polars_out_${p}pct.json" $D/xo/polars_${p}pct.parquet > "$P/logs_xo_polars_out_${p}pct.log" 2>&1; log "polars output $p% done"; done
for p in 25 50; do
  $PY "$EDA/scripts/spark_covis.py" --pq train.parquet --pct $p --master "local[8]" --json "$P/xo_spark_${p}pct_rep1.json" --eventdir $D/spark-events > "$P/logs_xo_spark_${p}pct_rep1.log" 2>&1; log "spark $p% rep1 done"
  $PY "$EDA/scripts/spark_covis.py" --pq train.parquet --pct $p --master "local[8]" --json "$P/xo_spark_${p}pct_rep2.json" --eventdir $D/spark-events --out $D/xo/spark_${p}pct.parquet --nosort > "$P/logs_xo_spark_${p}pct_rep2.log" 2>&1; log "spark $p% rep2 (with output) done"
done
T50=$($PY -c "import json; print(json.load(open('$P/xo_spark_50pct_rep1.json'))['t_total_s'])" 2>/dev/null || echo 99999)
log "spark 50% rep1 wall = $T50 s"
if $PY -c "import sys; sys.exit(0 if float('$T50') < 900 else 1)"; then
  log "starting spark 100% (30 min cap)"
  $PY - <<'PYEOF' > "$P/logs_xo_spark_100pct.log" 2>&1
import subprocess, json, time, os
EDA=os.path.expanduser("~/Desktop/big data analtyics/term project/eda"); P=f"{EDA}/pilots"; D=os.path.expanduser("~/data/otto/pilot_out")
cmd=[os.path.expanduser("~/miniconda3/bin/python3"), f"{EDA}/scripts/spark_covis.py","--pq","train.parquet","--pct","100","--master","local[8]","--json",f"{P}/xo_spark_100pct_rep1.json","--eventdir",f"{D}/spark-events"]
t0=time.time(); pr=subprocess.Popen(cmd, cwd=os.path.expanduser("~/data/otto"))
try: pr.wait(timeout=1800); status="completed" if pr.returncode==0 else f"failed_rc{pr.returncode}"
except subprocess.TimeoutExpired:
    pr.kill(); subprocess.run(["pkill","-f","spark_covis.py --pq train.parquet --pct 100"]); status="stopped_30min_cap"
json.dump({"status":status,"elapsed_s":round(time.time()-t0,1)}, open(f"{P}/xo_spark_100pct_status.json","w"), indent=1); print(status)
PYEOF
  log "spark 100%: $(cat "$P/xo_spark_100pct_status.json" | tr -d '\n')"
else log "spark 100% skipped (50% took $T50 s >= 900 s)"; fi
log "fingerprints"
$PY "$EDA/scripts/fingerprint.py" pandas "$P/xo_pandas_1pct.parquet" count polars "$D/xo/polars_1pct.parquet" len "$P/xo_fp_1pct.json" 2>&1 | tail -1
$PY "$EDA/scripts/fingerprint.py" pandas "$P/xo_pandas_5pct.parquet" count polars "$P/b1_polars_5pct.parquet" len "$P/xo_fp_5pct.json" 2>&1 | tail -1
$PY "$EDA/scripts/fingerprint.py" pandas "$P/xo_pandas_10pct.parquet" count polars "$EDA/verification/det_run1.parquet" len "$P/xo_fp_10pct.json" 2>&1 | tail -1
$PY "$EDA/scripts/fingerprint.py" spark "$D/xo/spark_25pct.parquet/*.parquet" count polars "$D/xo/polars_25pct.parquet" len "$P/xo_fp_25pct.json" 2>&1 | tail -1
$PY "$EDA/scripts/fingerprint.py" spark "$D/xo/spark_50pct.parquet/*.parquet" count polars "$D/xo/polars_50pct.parquet" len "$P/xo_fp_50pct.json" 2>&1 | tail -1
log ALL_DONE
