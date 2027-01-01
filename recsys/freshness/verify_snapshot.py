import argparse, json
import polars as pl
from sliding import pair_counts, sliding_pairs
from weights import PAIR_WEIGHT
from snapshots import SNAP_COLS, list_snapshots, rank_top, read_snapshot

STEP = 50_000
KEY = ["aid_a", "aid_b"]

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base", required=True)
ap.add_argument("--snap-dir", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--t-k", type=int, nargs="*")
ap.add_argument("--alpha", type=int, default=1)
ap.add_argument("--weight", choices=sorted(PAIR_WEIGHT), help="weighted matrix; default is pair counts")
a = ap.parse_args()

base = pl.scan_parquet(a.base)
hi = base.select(pl.col("aid_a").max()).collect().item() + 1
ev = pl.scan_parquet(f"{a.split}/test_sessions_full.parquet").filter((pl.col("session") % 100) < a.pct).collect()
R = {"alpha": a.alpha, "weight": a.weight or "count", "method": "top-20 rebuilt from base counts plus alpha * sliding pairs of test events with ts < t_k, compared row by row", "snapshots": []}
for t_k in a.t_k or list_snapshots(a.snap_dir):
    snap = read_snapshot(a.snap_dir, t_k)
    seen = ev.filter(pl.col("ts") < t_k)
    if not seen.height:
        new = None
    elif a.weight:
        new = sliding_pairs(seen).group_by(KEY).agg(PAIR_WEIGHT[a.weight].sum().alias("count")).collect()
    else:
        new = pair_counts(seen).rename({"n": "count"})
    diff = rows = 0
    for lo in range(0, max(hi, int(ev["aid"].max()) + 1), STEP):
        rng = (pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)
        c = base.filter(rng).collect().with_columns(pl.col("count").cast(pl.Int64))
        if new is not None:
            c = pl.concat([c, new.filter(rng).with_columns(pl.col("count").cast(pl.Int64) * a.alpha)]).group_by(KEY).agg(pl.col("count").sum())
        ref = rank_top(c); rows += ref.height
        j = ref.join(snap.filter(rng), on=["aid_a", "rank"], how="full", suffix="_s")
        diff += j.filter(pl.col("aid_b").is_null() | pl.col("aid_b_s").is_null() | (pl.col("aid_b") != pl.col("aid_b_s")) | (pl.col("count") != pl.col("count_s"))).height
    R["snapshots"].append({"t_k": t_k, "test_events_before_t_k": seen.height, "rows_rebuilt": rows, "rows_snapshot": snap.height, "differing_rows": diff})
    print(R["snapshots"][-1], flush=True)
assert R["snapshots"], "no snapshots found"
R["all_identical"] = all(s["differing_rows"] == 0 and s["rows_rebuilt"] == s["rows_snapshot"] for s in R["snapshots"])
json.dump(R, open(a.out, "w"), indent=1)
