import argparse, json, os, resource
import polars as pl
from recs import TYPES, WEIGHTS, evaluate, popularity, recommend
from snapgen import T0

DEV, HOLDOUT = ("0", "1", "2"), ("3", "4", "5", "6")
DAYS = DEV + HOLDOUT
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--clone", required=True)
ap.add_argument("--topk", required=True, help="folder with topk_general, topk_cartorder, topk_buy2buy (aid, aid_b, w)")
ap.add_argument("--out", required=True)
ap.add_argument("--betas", type=float, nargs="*", default=[1.0], help="buy2buy weights for the orders list; 1 is the fixed rule, others are candidates chosen on days 0-2")
a = ap.parse_args()
assert 1.0 in a.betas

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
pop = popularity(pl.scan_parquet(f"{a.split}/train_sessions.parquet"))
day = dict(test.group_by("session").agg(((pl.col("ts").max() - T0) // 86400).alias("day")).iter_rows())
labels = f"{a.split}/test_labels.jsonl"


def nb(name):
    return pl.read_parquet(f"{a.topk}/topk_{name}/*.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64))


def run(main, buy=None):
    pred = recommend(test, main, pop, nb_buy=buy)
    assert pred.height == len(day)
    e = evaluate(pred, labels, a.clone, group=day)
    by = e.pop("by_group")
    e["by_day"] = {str(d): by[d] for d in sorted(by)}
    return e


def pick(e, t):
    return {"hits": e["hits"][t], "labels": e["labels"][t], "by_day": {d: (v["hits"][t], v["labels"][t]) for d, v in e["by_day"].items()}}


def score(parts, days=None):
    """parts: {type: pick(...)}; recall per type and weighted total over the given days (all days if None)."""
    r = {}
    for t in TYPES:
        h, n = (parts[t]["hits"], parts[t]["labels"]) if days is None else map(sum, zip(*(parts[t]["by_day"][d] for d in days)))
        r[t] = h / n
    r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
    return {k: round(v, 5) for k, v in r.items()}


t0, t1 = pl.scan_parquet(f"{a.split}/train_sessions.parquet").select(pl.col("ts").min().alias("t0"), pl.col("ts").max().alias("t1")).collect().row(0)
general = run(nb("general").with_columns(pl.col("w") / float(t1 - t0))); print("general", general["recall20"], flush=True)
co = nb("cartorder")
cartorder = run(co); print("cartorder", cartorder["recall20"], flush=True)
b2b = nb("buy2buy")
orders = {}
for beta in sorted(set(a.betas)):
    orders[beta] = run(co, b2b.with_columns(pl.col("w") * beta))
    print("orders beta", beta, orders[beta]["recall20"]["orders"], flush=True)


def typed(beta):
    return {"clicks": pick(general, "clicks"), "carts": pick(cartorder, "carts"), "orders": pick(orders[beta], "orders")}


single = {t: pick(cartorder, t) for t in TYPES}
fixed = typed(1.0)
R = {"what": "type-specific matrix use: each of the three prediction lists is built from the matrix suited to that event type",
     "rule": {"clicks": "session history + time-weighted matrix (topk_general, w divided by the train time span as in progress/scripts/recall_eval_local.py)",
              "carts": "session history + click/cart/order-weighted matrix (topk_cartorder)",
              "orders": "session history + topk_cartorder + beta * topk_buy2buy for history items the session carted or ordered"},
     "matrices": os.path.basename(os.path.normpath(a.topk)), "eval_sessions": len(day),
     "single_matrix_cartorder": {"recall20": score(single), "by_day": {d: score(single, [d]) for d in DAYS}},
     "single_matrix_general": {"recall20": general["recall20"]},
     "fixed_rule_beta_1": {"recall20": score(fixed), "hits": {t: fixed[t]["hits"] for t in TYPES}, "labels": {t: fixed[t]["labels"] for t in TYPES},
                           "by_day": {d: score(fixed, [d]) for d in DAYS},
                           "gain_vs_single_cartorder": round(score(fixed)["total"] - score(single)["total"], 5)}}
if len(orders) > 1:
    dev = {b: score(typed(b), DEV) for b in orders}
    best = max(dev, key=lambda b: (dev[b]["total"], -b))
    R["beta_selection"] = {"rule": "beta chosen by weighted Recall@20 on days 0-2 only; days 3-6 reported for the chosen beta, beta=1 and the single cartorder matrix",
                           "candidates": sorted(orders), "dev_days_0_2": {str(b): dev[b] for b in sorted(dev)}, "chosen_beta": best,
                           "holdout_days_3_6": {"single_cartorder": score(single, HOLDOUT), "beta_1": score(fixed, HOLDOUT), f"beta_{best}": score(typed(best), HOLDOUT)},
                           "whole_week_chosen_beta": score(typed(best)),
                           "whole_week_orders_by_beta": {str(b): orders[b]["recall20"]["orders"] for b in sorted(orders)}}
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
