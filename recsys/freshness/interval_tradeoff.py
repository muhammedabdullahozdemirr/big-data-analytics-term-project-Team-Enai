import argparse, json, os
import polars as pl
from snapgen import T0

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--recall", nargs="+", required=True, help="name:path of run_variant.py outputs, static first")
ap.add_argument("--time-dir", required=True, help="folder with interval_time_<name>_<pct>pct.json from time_intervals.py")
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--notes", nargs="*", default=[])
ap.add_argument("--out", default=os.path.join(RES, "interval_tradeoff.json"))
a = ap.parse_args()

DAYS = [str(d) for d in range(7)]
t_pred = pl.read_parquet(f"{a.split}/test_sessions.parquet").group_by("session").agg(pl.col("ts").max().alias("t"))["t"]
rows, static = [], None
for item in a.recall:
    name, path = item.split(":", 1)
    r = json.load(open(path))
    assert r["matrix_sample"] == f"session % 100 < {a.pct}" and r["pair_rule"] == "sliding" and r["alpha"] == 1 and r["pred_sessions"] == t_pred.len()
    lk = r["leakage_check"]
    assert lk["violations"] == 0 and lk["sessions_checked"] == r["pred_sessions"] and lk["min_margin_s"] >= 1
    static = static or r
    iv = r["interval_s"]
    row = {"variant": name, "interval_s": iv, "updates": r["n_snapshots"] - 1, "recall_source": os.path.relpath(path, RES),
           "recall20": r["recall20"], "gain_vs_static": round(r["recall20"]["total"] - static["recall20"]["total"], 5),
           "by_day": {d: r["by_day"][d]["recall20"] for d in DAYS},
           "gain_vs_static_by_day": {d: round(r["by_day"][d]["recall20"]["total"] - static["by_day"][d]["recall20"]["total"], 5) for d in DAYS},
           "leakage_check": lk,
           "mean_staleness_s": iv / 2 if iv else round(float((t_pred - T0).mean()), 1),
           "mean_staleness_note": "interval / 2 (derived, not measured)" if iv else "matrix never updated: mean of (prediction time - start of test week) over the test sessions"}
    tp = f"{a.time_dir}/interval_time_{name}_{a.pct}pct.json"
    t = json.load(open(tp)) if os.path.exists(tp) else None
    if t is None or t.get("skipped"):
        row["timing"] = {"measured": False, "reason": "timing skipped by the power rule" if t else "timing not run", "measurement": t and t["measurement"]}
    else:
        assert t["interval_s"] == iv and t["updates"] == row["updates"] and t["matrix_sample"] == r["matrix_sample"]
        s = t["incremental_summary"]
        row["timing"] = {"measured": True, "source": os.path.relpath(tp, RES), "passes": t["passes"], "initial_build_s": t["prepare_median_s"],
                         "incremental_refresh_median_s": s.get("median_s"), "incremental_refresh_p95_s": s.get("p95_s"), "incremental_refresh_max_s": s.get("max_s"),
                         "incremental_refresh_sum_s": s["sum_s"], "total_compute_s": t["total_compute_s"], "median_touched_items": s.get("median_touched_items"),
                         "power": t["measurement"]["power"], "started_while_busy": t["measurement"]["started_while_busy"], "decisions": t["measurement"]["decisions"]}
    rows.append(row)

R = {"what": "cost and benefit of the update interval for the count matrix: static, daily, hourly and 15-minute snapshots",
     "metric": "official OTTO evaluator, weighted Recall@20 (0.1 clicks + 0.3 carts + 0.6 orders), all test sessions; day = (prediction time - start of test week) // 86400",
     "leakage_rule": "a session predicted at time t uses the newest snapshot with T_k <= t, and the newest pair in that snapshot is older than t; checked for every prediction",
     "matrix_sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "eval_sessions": t_pred.len(),
     "timing_note": "initial_build_s for non-static policies also stages the test-week pairs per snapshot; total_compute_s = initial_build_s + sum of incremental refreshes; "
                    "Recall runs are not timed",
     "decisions": a.notes, "variants": rows}
os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
json.dump(R, open(a.out, "w"), indent=1)
for r in rows:
    t = r["timing"]
    print(r["variant"], r["updates"], r["recall20"]["total"], r["gain_vs_static"], r["mean_staleness_s"], t.get("incremental_refresh_median_s"), t.get("total_compute_s"))
