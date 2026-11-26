import argparse, json, resource
import polars as pl
from leakage import assert_no_leak, assign_snapshots
from recs import evaluate, popularity, recommend
from snapshots import list_snapshots, read_snapshot, snapshot_info

T0 = 1661119200

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--clone", required=True)
ap.add_argument("--snap-dir", required=True)
ap.add_argument("--snap-stats", required=True)
ap.add_argument("--variant", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()

st = json.load(open(a.snap_stats))
times = list_snapshots(a.snap_dir)
assert times == [s["t_k"] for s in st["snapshots"]]
test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
assigned = assign_snapshots(test.group_by("session").agg(pl.col("ts").max().alias("t")), [snapshot_info(a.snap_dir, t) for t in times])
R = {"variant": a.variant, "interval_s": st["interval_s"], "matrix_sample": st["matrix_sample"], "pair_rule": st["pair_rule"],
     "eval_sessions": "all", "n_snapshots": len(times), "leakage_check": assert_no_leak(assigned)}

pop = popularity(pl.scan_parquet(f"{a.split}/train_sessions.parquet"))
preds, used = [], 0
for (t_k,), grp in assigned.partition_by("t_k", as_dict=True).items():
    nb = read_snapshot(a.snap_dir, t_k).select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("count").alias("w"))
    preds.append(recommend(test.join(grp.select("session"), on="session", how="semi"), nb, pop))
    used += 1
    print(f"snapshot {t_k}: {grp.height:,} sessions", flush=True)
pred = pl.concat(preds)
assert pred.height == assigned.height == pred["session"].n_unique()
R["snapshots_used"] = used; R["pred_sessions"] = pred.height

day = dict(assigned.select("session", ((pl.col("t") - T0) // 86400).alias("day")).iter_rows())
R.update(evaluate(pred, f"{a.split}/test_labels.jsonl", a.clone, group=day))
by = R.pop("by_group")
R["by_day"] = {str(d): by[d] for d in sorted(by)}
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
