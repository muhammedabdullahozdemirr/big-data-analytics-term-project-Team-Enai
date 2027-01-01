import argparse, json, os, resource
import polars as pl
from leakage import assert_no_leak, assign_snapshots
from recs import TYPES, WEIGHTS, evaluate, popularity, recommend
from snapgen import T0, iter_snapshots
from weights import PAIR_WEIGHT, SPAN

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--clone", required=True)
ap.add_argument("--base-dir", required=True, help="folder with base_general_<pct>pct.parquet and base_cartorder_<pct>pct.parquet")
ap.add_argument("--stats-dir", default=RES)
ap.add_argument("--topk", required=True, help="folder with topk_buy2buy (aid, aid_b, w); used as a static matrix")
ap.add_argument("--out", required=True)
ap.add_argument("--interval", type=int, default=3600)
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--n-snapshots", type=int, help="stop after this many snapshots (default: whole test week)")
a = ap.parse_args()

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
pop = popularity(pl.scan_parquet(f"{a.split}/train_sessions.parquet"))
day = dict(sessions.select("session", ((pl.col("t") - T0) // 86400).alias("day")).iter_rows())
b2b = pl.read_parquet(f"{a.topk}/topk_buy2buy/*.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64))
LISTS = {"general": {"clicks": lambda sub, nb: recommend(sub, nb, pop)},
         "cartorder": {"carts": lambda sub, nb: recommend(sub, nb, pop), "orders": lambda sub, nb: recommend(sub, nb, pop, nb_buy=b2b)}}
SCALE = {"general": float(SPAN), "cartorder": 1.0}
preds, checks, info = {}, {"static": [], "fresh": []}, {}


def predict(name, tag, snap, grp):
    if not grp.height:
        return
    checks[tag].append(assert_no_leak(assign_snapshots(grp, [{"t_k": snap["t_k"], "max_t_avail": snap["max_t_avail"]}])))
    nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", (pl.col("count") / SCALE[name]).alias("w"))
    sub = test.join(grp.select("session"), on="session", how="semi")
    for lst, fn in LISTS[name].items():
        preds.setdefault((tag, lst), []).append(fn(sub, nb))


for name in LISTS:
    base, stats = f"{a.base_dir}/base_{name}_{a.pct}pct.parquet", f"{a.stats_dir}/base_{name}_{a.pct}pct.json"
    assert json.load(open(stats))["weight"] == name
    n, prev, pending, delta = 0, None, sessions, 0
    for s in iter_snapshots(a.split, base, stats, a.interval, a.pct, a.n_snapshots, weight=PAIR_WEIGHT[name]):
        n += 1; delta += s["new_raw_pairs"]
        if prev is None:
            predict(name, "static", s, sessions)
        else:
            predict(name, "fresh", prev, pending.filter(pl.col("t") < s["t_k"]))
            pending = pending.filter(pl.col("t") >= s["t_k"])
        prev = s
        print(f"{name} snapshot {n}: {s['t_k']}", flush=True)
    predict(name, "fresh", prev, pending)
    info[name] = {"base": os.path.basename(base), "n_snapshots": n, "test_week_weight_sum": delta}


def pick(e, t):
    return {"hits": e["hits"][t], "labels": e["labels"][t], "by_day": {d: (v["hits"][t], v["labels"][t]) for d, v in e["by_group"].items()}}


def score(parts, d=None):
    r = {t: (parts[t]["hits"] / parts[t]["labels"]) if d is None else parts[t]["by_day"][d][0] / parts[t]["by_day"][d][1] for t in TYPES}
    r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
    return {k: round(v, 5) for k, v in r.items()}


R = {"what": "type-specific matrix use (I11 fixed rule) on sliding-rule weighted matrices, static vs refreshed with test-week pairs",
     "rule": {"clicks": "session history + time-weighted matrix", "carts": "session history + click/cart/order-weighted matrix",
              "orders": "session history + click/cart/order-weighted matrix + static topk_buy2buy for history items the session carted or ordered"},
     "interval_s": a.interval, "matrix_sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "matrices": info, "eval_sessions": sessions.height,
     "references": {"typed_static_batch_rule_matrices": 0.51981, "count_matrix_hourly_sliding": 0.51822}, "leakage_check": {}, "single_matrix_all_lists": {}}
for tag in ("static", "fresh"):
    c = checks[tag]
    assert sum(x["sessions_checked"] for x in c) == sessions.height * len(LISTS)
    R["leakage_check"][tag] = {"sessions_checked": sum(x["sessions_checked"] for x in c), "violations": 0, "min_margin_s": min(x["min_margin_s"] for x in c)}
    parts = {}
    for lst in TYPES:
        pred = pl.concat(preds.pop((tag, lst)))
        assert pred.height == sessions.height == pred["session"].n_unique()
        e = evaluate(pred, f"{a.split}/test_labels.jsonl", a.clone, group=day)
        parts[lst] = pick(e, lst)
        if lst != "orders":
            R["single_matrix_all_lists"][f"{'general' if lst == 'clicks' else 'cartorder'}_{tag}"] = e["recall20"]
        print(tag, lst, e["recall20"], flush=True)
    R[tag] = {"recall20": score(parts), "hits": {t: parts[t]["hits"] for t in TYPES}, "labels": {t: parts[t]["labels"] for t in TYPES},
              "by_day": {str(d): score(parts, d) for d in sorted(set(day.values()))}}
R["gain_fresh_vs_static"] = {"total": round(R["fresh"]["recall20"]["total"] - R["static"]["recall20"]["total"], 5),
                             "by_day": {d: round(R["fresh"]["by_day"][d]["total"] - R["static"]["by_day"][d]["total"], 5) for d in R["fresh"]["by_day"]}}
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
