import sys, json, time, resource, os
import polars as pl

PQ, PCT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
MAX_EVENTS, WINDOW = 30, 24 * 3600
t0 = time.time()
lf = pl.scan_parquet(PQ).filter((pl.col("session") % 100) < PCT)
n_sess = lf.select(pl.col("session").n_unique()).collect(engine="streaming").item()
n_ev = lf.select(pl.len()).collect(engine="streaming").item()

# last 30 events per session
last = (lf.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
          .with_columns(pl.int_range(pl.len()).over("session").alias("r"))
          .filter(pl.col("r") < MAX_EVENTS).drop("r"))
pairs = (last.join(last, on="session", suffix="_b")
             .filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
             .select("aid", "aid_b"))
t1 = time.time()
raw = pairs.select(pl.len()).collect(engine="streaming").item()
t2 = time.time()
agg = pairs.group_by("aid", "aid_b").len().collect(engine="streaming")
t3 = time.time()
distinct = agg.height
if len(sys.argv) > 4: (agg if os.environ.get("NOSORT") else agg.sort(["aid", "aid_b"])).write_parquet(sys.argv[4])
mem_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1 << 20)
R = {"pct": PCT, "sessions": int(n_sess), "events": int(n_ev), "events_after_cap": int(last.select(pl.len()).collect(engine="streaming").item()),
     "raw_pairs": int(raw), "distinct_pairs": int(distinct), "pairs_per_session": round(raw / n_sess, 2),
     "t_count_raw_s": round(t2 - t1, 1), "t_groupby_s": round(t3 - t2, 1), "t_total_s": round(time.time() - t0, 1), "peak_rss_mb": round(mem_mb, 0)}
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R))
