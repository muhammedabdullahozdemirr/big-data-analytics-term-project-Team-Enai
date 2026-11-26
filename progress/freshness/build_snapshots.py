import argparse, json, os, shutil
import polars as pl
from sliding import sliding_pairs
from snapshots import rank_top, write_snapshot

T0, WEEK, STEP = 1661119200, 7 * 86400, 250_000
KEY = ["aid_a", "aid_b"]

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base", required=True)
ap.add_argument("--base-stats", required=True)
ap.add_argument("--out-dir", required=True)
ap.add_argument("--stats", required=True)
ap.add_argument("--interval", type=int, default=0, help="seconds between snapshots; 0 = only the static snapshot at T0")
ap.add_argument("--pct", type=int, default=20)
a = ap.parse_args()

bs = json.load(open(a.base_stats))
assert bs["sample"] == f"session % 100 < {a.pct}" and bs["max_t_avail"] < T0
base = pl.scan_parquet(a.base)
shutil.rmtree(a.out_dir, ignore_errors=True)

hi = base.select(pl.col("aid_a").max()).collect().item() + 1
top = pl.concat([rank_top(base.filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)).collect()) for lo in range(0, hi, STEP)])
s0 = top
max_ta = bs["max_t_avail"]
write_snapshot(top, a.out_dir, T0, max_ta)
R = {"interval_s": a.interval, "matrix_sample": bs["sample"], "pair_rule": "sliding", "base": os.path.basename(a.base),
     "snapshots": [{"t_k": T0, "max_t_avail": max_ta, "new_raw_pairs": 0, "touched_items": 0, "rows": top.height}]}

if a.interval:
    n_snap = -(-WEEK // a.interval)
    ev = pl.scan_parquet(f"{a.split}/test_sessions_full.parquet").filter((pl.col("session") % 100) < a.pct).collect()
    delta = (sliding_pairs(ev).select(*KEY, "t_avail", ((pl.col("t_avail") - T0) // a.interval + 1).alias("k"))
             .filter(pl.col("k") < n_snap).group_by("k", *KEY).agg(pl.len().cast(pl.Int64).alias("n"), pl.col("t_avail").max()).collect())
    assert delta["t_avail"].min() >= T0
    base_for = base.join(delta.select(KEY).unique().lazy(), on=KEY, how="inner").collect(engine="streaming")
    for k in range(1, n_snap):
        t_k = T0 + k * a.interval
        dk = delta.filter(pl.col("k") == k)
        if dk.height:
            assert dk["t_avail"].min() >= t_k - a.interval and dk["t_avail"].max() < t_k
            touched = dk.select("aid_a").unique()
            cum = delta.filter(pl.col("k") <= k).join(touched, on="aid_a", how="semi").group_by(KEY).agg(pl.col("n").sum())
            cand = cum.join(base_for, on=KEY, how="left").select(*KEY, (pl.col("n") + pl.col("count").fill_null(0)).alias("count"))
            old = s0.join(touched, on="aid_a", how="semi").join(cand, on=KEY, how="anti").select(*KEY, "count")
            top = pl.concat([top.join(touched, on="aid_a", how="anti"), rank_top(pl.concat([cand, old]))])
            max_ta = max(max_ta, dk["t_avail"].max())
        write_snapshot(top, a.out_dir, t_k, max_ta)
        R["snapshots"].append({"t_k": t_k, "max_t_avail": max_ta, "new_raw_pairs": int(dk["n"].sum()),
                               "touched_items": dk["aid_a"].n_unique(), "rows": top.height})
        print(f"snapshot {k}/{n_snap - 1}", flush=True)
json.dump(R, open(a.stats, "w"), indent=1); print(json.dumps(R, indent=1)[:3000])
