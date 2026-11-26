import sys, json, time, threading, os, resource, signal
import pandas as pd, numpy as np, polars as pl, psutil
PQ, PCT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
MEM_LIMIT_GB, TIME_LIMIT_S = 12.0, 600
R = {"engine": "pandas", "pct": PCT, "status": "running"}
t0 = time.time(); proc = psutil.Process(); peak = {"rss": 0}
def finish(status, **kw):
    R.update(status=status, t_total_s=round(time.time() - t0, 1), peak_rss_gib=round(max(peak["rss"], proc.memory_info().rss) / 2**30, 2), **kw)
    json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R)); os._exit(0)
def watchdog():
    while True:
        rss = proc.memory_info().rss; peak["rss"] = max(peak["rss"], rss)
        if rss > MEM_LIMIT_GB * 2**30: finish("aborted_memory_limit", limit_gb=MEM_LIMIT_GB, phase=R.get("phase"))
        if time.time() - t0 > TIME_LIMIT_S: finish("aborted_time_limit", limit_s=TIME_LIMIT_S, phase=R.get("phase"))
        time.sleep(0.2)
threading.Thread(target=watchdog, daemon=True).start()
R["phase"] = "load"
df = pl.scan_parquet(PQ).filter((pl.col("session") % 100) < PCT).select("session", "aid", "ts", "idx").collect(engine="streaming").to_pandas()
R["events"] = int(len(df)); R["sessions"] = int(df["session"].nunique()); R["t_load_s"] = round(time.time() - t0, 1)
R["phase"] = "last30"
df.sort_values(["session", "ts", "idx"], ascending=[True, False, False], inplace=True, kind="mergesort")
df["r"] = df.groupby("session", sort=False).cumcount()
last = df[df["r"] < 30][["session", "aid", "ts"]].reset_index(drop=True); del df
R["events_after_cap"] = int(len(last)); R["t_cap_s"] = round(time.time() - t0, 1)
R["phase"] = "self_join"
pairs = last.merge(last, on="session", suffixes=("", "_b"))
pairs = pairs[(pairs["aid"] != pairs["aid_b"]) & ((pairs["ts"] - pairs["ts_b"]).abs() <= 86400)][["aid", "aid_b"]]
R["raw_pairs"] = int(len(pairs)); R["t_join_s"] = round(time.time() - t0, 1)
R["phase"] = "groupby"
agg = pairs.groupby(["aid", "aid_b"], sort=False).size().reset_index(name="count"); del pairs
R["distinct_pairs"] = int(len(agg)); R["t_compute_s"] = round(time.time() - t0, 1); R["peak_rss_gib_before_write"] = round(max(peak["rss"], proc.memory_info().rss) / 2**30, 2)
agg.to_parquet(OUT.replace(".json", ".parquet"), index=False)
finish("completed")
