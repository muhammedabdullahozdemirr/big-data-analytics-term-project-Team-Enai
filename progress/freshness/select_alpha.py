import argparse, json

TYPES = ("clicks", "carts", "orders")
WEIGHTS = {"clicks": 0.10, "carts": 0.30, "orders": 0.60}
DEV, HOLDOUT = ("0", "1", "2"), ("3", "4", "5", "6")

ap = argparse.ArgumentParser()
ap.add_argument("--runs", nargs="+", required=True, help="run_variant.py outputs, one per alpha (alpha=1 must be included)")
ap.add_argument("--out", required=True)
a = ap.parse_args()


def recall(run, days):
    r = {t: sum(run["by_day"][d]["hits"][t] for d in days) / sum(run["by_day"][d]["labels"][t] for d in days) for t in TYPES}
    r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
    return {k: round(v, 5) for k, v in r.items()}


runs = {r.get("alpha", 1): r for r in (json.load(open(p)) for p in a.runs)}
assert 1 in runs and len({(r["interval_s"], r["matrix_sample"], r["pair_rule"]) for r in runs.values()}) == 1
assert all(r["leakage_check"]["violations"] == 0 for r in runs.values())
dev = {al: recall(runs[al], DEV) for al in sorted(runs)}
best = max(dev, key=lambda al: (dev[al]["total"], -al))
R = {"rule": "alpha chosen by weighted Recall@20 on days 0-2 only; days 3-6 reported for the chosen alpha and alpha=1",
     "interval_s": runs[1]["interval_s"], "matrix_sample": runs[1]["matrix_sample"], "candidates": sorted(runs),
     "dev_days_0_2": {str(al): dev[al] for al in dev}, "chosen_alpha": best,
     "holdout_days_3_6": {"alpha_1": recall(runs[1], HOLDOUT), f"alpha_{best}": recall(runs[best], HOLDOUT)},
     "holdout_by_day": {d: {"alpha_1": runs[1]["by_day"][d]["recall20"], f"alpha_{best}": runs[best]["by_day"][d]["recall20"]} for d in HOLDOUT}}
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
