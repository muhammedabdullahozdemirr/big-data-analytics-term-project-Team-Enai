import argparse, json, os, resource
import polars as pl
from leakage import assert_no_leak, assign_snapshots
from recs import evaluate, popularity, recommend
from snapgen import T0, iter_snapshots
from snapshots import list_snapshots, read_snapshot, snapshot_info

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--clone", required=True)
ap.add_argument("--variant", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--snap-dir", help="read snapshots written by build_snapshots.py")
ap.add_argument("--snap-stats")
ap.add_argument("--base", help="build snapshots on the fly instead of reading them (nothing is written)")
ap.add_argument("--base-stats")
ap.add_argument("--interval", type=int)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--alpha", type=int, default=1, help="weight of test-week pair counts (on-the-fly mode)")
a = ap.parse_args()


def stored():
    st = json.load(open(a.snap_stats))
    times = list_snapshots(a.snap_dir)
    assert times == [s["t_k"] for s in st["snapshots"]]
    raw = {s["t_k"]: s["new_raw_pairs"] for s in st["snapshots"]}
    for t_k in times:
        yield {**snapshot_info(a.snap_dir, t_k), "top": read_snapshot(a.snap_dir, t_k), "new_raw_pairs": raw[t_k]}


if a.snap_dir:
    st = json.load(open(a.snap_stats))
    snaps, R = stored(), {"variant": a.variant, "interval_s": st["interval_s"], "matrix_sample": st["matrix_sample"], "pair_rule": st["pair_rule"]}
else:
    snaps = iter_snapshots(a.split, a.base, a.base_stats, a.interval, a.pct, alpha=a.alpha)
    R = {"variant": a.variant, "interval_s": a.interval, "matrix_sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "base": os.path.basename(a.base),
         "alpha": a.alpha, "score": "base count + alpha * test-week count"}

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
pop = popularity(pl.scan_parquet(f"{a.split}/train_sessions.parquet"))

preds, checks = [], []


def predict(snap, grp):
    if not grp.height:
        return
    checks.append(assert_no_leak(assign_snapshots(grp, [{"t_k": snap["t_k"], "max_t_avail": snap["max_t_avail"]}])))
    nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", pl.col("count").alias("w"))
    preds.append(recommend(test.join(grp.select("session"), on="session", how="semi"), nb, pop))


n_snap, prev, pending, delta_total, delta_day1 = 0, None, sessions, 0, 0
for s in snaps:
    n_snap += 1
    delta_total += s["new_raw_pairs"]
    delta_day1 += s["new_raw_pairs"] if s["t_k"] <= T0 + 86400 else 0
    if prev is not None:
        predict(prev, pending.filter(pl.col("t") < s["t_k"]))
        pending = pending.filter(pl.col("t") >= s["t_k"])
    prev = s
    print(f"snapshot {n_snap}: {s['t_k']}", flush=True)
predict(prev, pending)
used = len(preds)

pred = pl.concat(preds)
assert pred.height == sessions.height == pred["session"].n_unique()
R.update({"delta_raw_pairs_total": delta_total, "delta_raw_pairs_first_day": delta_day1, "eval_sessions": "all", "n_snapshots": n_snap, "snapshots_used": used, "pred_sessions": pred.height,
          "leakage_check": {"sessions_checked": sum(c["sessions_checked"] for c in checks), "violations": 0,
                            "min_margin_s": min(c["min_margin_s"] for c in checks)}})
assert R["leakage_check"]["sessions_checked"] == sessions.height

day = dict(sessions.select("session", ((pl.col("t") - T0) // 86400).alias("day")).iter_rows())
R.update(evaluate(pred, f"{a.split}/test_labels.jsonl", a.clone, group=day))
by = R.pop("by_group")
R["by_day"] = {str(d): by[d] for d in sorted(by)}
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
