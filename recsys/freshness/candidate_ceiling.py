import argparse, json, os, resource, sys
import polars as pl
from leakage import assert_no_leak, assign_snapshots
from recs import HIST, TYPES, WEIGHTS
from snapgen import STEP, T0, iter_snapshots
from snapshots import rank_top
from weights import PAIR_WEIGHT, SPAN

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
KS, CAP, CHUNK = (20, 50, 100, 200), 20, 50_000
K = max(KS)
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base-dir", required=True, help="folder with base_counts, base_general and base_cartorder <pct>pct.parquet")
ap.add_argument("--stats-dir", default=RES)
ap.add_argument("--topk", required=True, help="folder with topk_buy2buy")
ap.add_argument("--out", required=True)
ap.add_argument("--stages", nargs="+", default=["count_static", "typed", "count_hourly", "deep"])
ap.add_argument("--deep", type=int, default=50, help="neighbours per item in the deep static variant")
ap.add_argument("--interval", type=int, default=3600)
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--n-snapshots", type=int)
a = ap.parse_args()

EXPECT = {"count_static": ("full_static_100pct.json", None), "count_hourly": ("full_hourly_100pct.json", None),
          "typed_static": ("final_typed_hourly_100pct.json", "static"), "final_typed_hourly": ("final_typed_hourly_100pct.json", "fresh")}
SCALE = {"counts": 1.0, "general": float(SPAN), "cartorder": 1.0}
WEIGHT = {"counts": None, **PAIR_WEIGHT}

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
DAY = sessions.select("session", ((pl.col("t") - T0) // 86400).cast(pl.Int32).alias("day"))
pop = (pl.scan_parquet(f"{a.split}/train_sessions.parquet").group_by("aid").len().sort(["len", "aid"], descending=[True, False])
         .head(K).collect(engine="streaming")["aid"].to_list())
# first 20 popular items keep the scores of recs.recommend (0.020 .. 0.001); the rest get scores <= 0, below every other candidate
POP = pl.DataFrame({"cand": pop, "p": [CAP - r for r in range(K)]}, schema={"cand": pl.Int32, "p": pl.Int32}).select("cand", (pl.col("p").cast(pl.Float64) * 1e-3).alias("score"))
b2b = pl.read_parquet(f"{a.topk}/topk_buy2buy/*.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64))

rows = {t: [] for t in TYPES}
with open(f"{a.split}/test_labels.jsonl") as f:
    for line in f:
        d = json.loads(line); s, l = d["session"], d["labels"]
        if l.get("clicks") is not None:
            rows["clicks"].append((s, l["clicks"]))
        for t in ("carts", "orders"):
            rows[t].extend((s, x) for x in set(l.get(t, [])))
LAB = {t: pl.DataFrame(rows[t], schema={"session": pl.Int32, "cand": pl.Int32}, orient="row") for t in TYPES}
DEN = {t: LAB[t].group_by("session").agg(pl.len().clip(upper_bound=CAP).cast(pl.Int64).alias("d")).join(DAY, on="session") for t in TYPES}
LABELS = {t: int(DEN[t]["d"].sum()) for t in TYPES}
LABELS_DAY = {t: dict(DEN[t].group_by("day").agg(pl.col("d").sum()).iter_rows()) for t in TYPES}
del rows

ACC, POOL, CHECK = {}, {}, {}


def lists(sub, nb, nb_buy=None):
    """recs.recommend with a list of K instead of 20. Yields per chunk: (session, cand, rk) and candidates per session before the popularity fill."""
    hist = (sub.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
               .unique(subset=["session", "aid"], keep="first", maintain_order=True)
               .with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < HIST).select("session", "aid", "rk"))
    ids_all = hist["session"].unique().sort()
    bought = sub.filter(pl.col("type") > 0).select("session", "aid").unique() if nb_buy is not None else None
    for i in range(0, len(ids_all), CHUNK):
        ids = ids_all[i:i + CHUNK]; h = hist.filter(pl.col("session").is_in(ids.implode()))
        hist_part = h.select("session", pl.col("aid").alias("cand"), (1000 - pl.col("rk")).cast(pl.Float64).alias("score") * 1e6)
        cov = h.join(nb, on="aid", how="inner").select("session", pl.col("aid_b").alias("cand"), pl.col("w").cast(pl.Float64).alias("score"))
        if nb_buy is not None:
            cov = pl.concat([cov, h.join(bought, on=["session", "aid"], how="semi").join(nb_buy, on="aid", how="inner")
                                   .select("session", pl.col("aid_b").alias("cand"), pl.col("w").cast(pl.Float64).alias("score"))])
        cov = cov.group_by("session", "cand").agg(pl.col("score").sum())
        cov = cov.join(h.select("session", pl.col("aid").alias("cand")), on=["session", "cand"], how="anti")
        pp = pl.DataFrame({"session": ids}, schema={"session": pl.Int32}).join(POP, how="cross").select("session", "cand", "score")
        pp = pp.join(hist_part.select("session", "cand"), on=["session", "cand"], how="anti").join(cov.select("session", "cand"), on=["session", "cand"], how="anti")
        pool = pl.concat([hist_part.select("session"), cov.select("session")]).group_by("session").len()
        allc = pl.concat([hist_part, cov, pp]).sort(["session", "score", "cand"], descending=[False, True, False])
        yield allc.with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < K).select("session", "cand", "rk"), pool


def run_list(system, lst, types, sub, nb, nb_buy=None):
    """Hits per day and k. A session's hits are capped at min(20, its labels), the denominator of the official metric."""
    pk = POOL.setdefault((system, lst), {"sessions": 0, "sum": 0, **{f"ge{k}": 0 for k in KS}})
    for top, pool in lists(sub, nb, nb_buy):
        assert top.height == pool.height * K
        pk["sessions"] += pool.height; pk["sum"] += int(pool["len"].sum())
        for k in KS:
            pk[f"ge{k}"] += pool.filter(pl.col("len") >= k).height
        for t in types:
            g = (top.join(LAB[t], on=["session", "cand"], how="inner").group_by("session").agg([(pl.col("rk") < k).sum().cast(pl.Int64).alias(f"h{k}") for k in KS])
                    .join(DEN[t], on="session").group_by("day").agg([pl.min_horizontal(f"h{k}", "d").sum().alias(f"h{k}") for k in KS]))
            acc = ACC.setdefault((system, t), {})
            for r in g.iter_rows(named=True):
                dd = acc.setdefault(r["day"], dict.fromkeys(KS, 0))
                for k in KS:
                    dd[k] += r[f"h{k}"]


def predict(system, name, snap, grp):
    if not grp.height:
        return
    CHECK.setdefault(system, []).append(assert_no_leak(assign_snapshots(grp, [{"t_k": snap["t_k"], "max_t_avail": snap["max_t_avail"]}])))
    nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", (pl.col("count") / SCALE[name]).alias("w"))
    sub = test.join(grp.select("session"), on="session", how="semi")
    if name == "counts":
        run_list(system, "all", TYPES, sub, nb)
    elif name == "general":
        run_list(system, "clicks", ("clicks",), sub, nb)
    else:
        run_list(system, "carts", ("carts",), sub, nb)
        run_list(system, "orders", ("orders",), sub, nb, b2b)


def base_of(name):
    stats = json.load(open(f"{a.stats_dir}/base_{name}_{a.pct}pct.json"))
    assert stats.get("weight", "counts") == name or name == "counts"
    return f"{a.base_dir}/base_{name}_{a.pct}pct.parquet", f"{a.stats_dir}/base_{name}_{a.pct}pct.json", stats


def static_top(name, depth):
    path, _, stats = base_of(name)
    base = pl.scan_parquet(path)
    hi = base.select(pl.col("aid_a").max()).collect().item() + 1
    top = pl.concat([rank_top(base.filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)).collect(), k=depth) for lo in range(0, hi, STEP)])
    return {"t_k": T0, "max_t_avail": stats["max_t_avail"], "top": top}


def hourly(name, sys_static, sys_fresh):
    path, stats_path, _ = base_of(name)
    n, prev, pending = 0, None, sessions
    for s in iter_snapshots(a.split, path, stats_path, a.interval, a.pct, a.n_snapshots, weight=WEIGHT[name]):
        n += 1
        if prev is None:
            if sys_static:
                predict(sys_static, name, s, sessions)
        else:
            predict(sys_fresh, name, prev, pending.filter(pl.col("t") < s["t_k"]))
            pending = pending.filter(pl.col("t") >= s["t_k"])
        prev = s
        print(f"{name} snapshot {n}: {s['t_k']}", flush=True)
    predict(sys_fresh, name, prev, pending)
    return n


def recall(hits, labels):
    r = {t: hits[t] / labels[t] for t in TYPES}
    r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
    return {x: round(v, 5) for x, v in r.items()}


def summary(system, lists_used, extra):
    days = sorted(ACC[(system, "clicks")])
    by_k = {}
    for k in KS:
        hits = {t: sum(ACC[(system, t)][d][k] for d in ACC[(system, t)]) for t in TYPES}
        by_k[str(k)] = {"recall": recall(hits, LABELS), "hits": hits,
                        "by_day": {str(d): recall({t: ACC[(system, t)].get(d, {}).get(k, 0) for t in TYPES}, {t: LABELS_DAY[t][d] for t in TYPES})["total"] for d in days}}
    c = CHECK[system]
    assert sum(x["sessions_checked"] for x in c) == sessions.height * extra["matrices"]
    S = {**extra, "leakage_check": {"sessions_checked": sum(x["sessions_checked"] for x in c), "violations": 0, "min_margin_s": min(x["min_margin_s"] for x in c)},
         "labels": LABELS, "by_k": by_k,
         "gain_over_k20": {str(k): {x: round(by_k[str(k)]["recall"][x] - by_k["20"]["recall"][x], 5) for x in (*TYPES, "total")} for k in KS[1:]},
         "pool_before_popularity_fill": {l: {"mean_candidates": round(POOL[(system, l)]["sum"] / POOL[(system, l)]["sessions"], 2),
                                             **{f"share_sessions_with_at_least_{k}": round(POOL[(system, l)][f"ge{k}"] / POOL[(system, l)]["sessions"], 4) for k in KS}} for l in lists_used}}
    if system in EXPECT and a.pct == 100 and not a.n_snapshots:
        f, key = EXPECT[system]
        ref = json.load(open(f"{RES}/{f}")); ref = ref[key] if key else ref
        S["k20_check"] = {"reference_file": f, "reference_hits": ref["hits"], "reference_recall20": ref["recall20"], "hits_equal": by_k["20"]["hits"] == ref["hits"],
                          "recall_equal": by_k["20"]["recall"] == ref["recall20"]}
    return S


R = json.load(open(a.out)) if os.path.exists(a.out) else {}
R.update({"what": "Recall when the candidate list grows from 20 to 50, 100 and 200; same matrices, same scoring and same leakage rule as the Recall@20 runs",
          "k": list(KS), "matrix_sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "eval_sessions": sessions.height,
          "metric": "hits in the first k candidates / official Recall@20 denominator (clicks 1, carts and orders min(20, labels)); hits of one session are capped at that denominator, "
                    "so k=20 is the official Recall@20 and larger k is the recall a perfect re-ranker of the k candidates could reach",
          "candidate_order": "recs.recommend order (session history, then summed neighbour weights, then popular items); popular items 21..200 are placed after all other candidates",
          "evaluator": "Polars join against test_labels.jsonl; k=20 hit counts are compared with the official-evaluator runs (k20_check)",
          "neighbours_per_item": 20, "history_items": HIST})
R.setdefault("systems", {})


def save(system, lists_used, extra):
    S = summary(system, lists_used, extra)
    R["systems"][system] = S
    R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
    json.dump(R, open(a.out, "w"), indent=1)
    print(system, {k: v["recall"] for k, v in S["by_k"].items()}, S.get("k20_check"), flush=True)
    if "k20_check" in S and not (S["k20_check"]["hits_equal"] and S["k20_check"]["recall_equal"]):
        R["stopped"] = f"k=20 of {system} does not match {S['k20_check']['reference_file']}; run stopped"
        json.dump(R, open(a.out, "w"), indent=1)
        sys.exit(f"k=20 mismatch for {system}")


TYPED = ("clicks", "carts", "orders")
for stage in a.stages:
    if stage == "count_static":
        predict("count_static", "counts", static_top("counts", 20), sessions)
        save("count_static", ("all",), {"matrix": "pair counts", "refresh": "none", "matrices": 1})
    elif stage == "typed":
        n = [hourly(name, "typed_static", "final_typed_hourly") for name in ("general", "cartorder")]
        save("typed_static", TYPED, {"matrix": "typed (I11 fixed rule)", "refresh": "none", "matrices": 2})
        save("final_typed_hourly", TYPED, {"matrix": "typed (I11 fixed rule)", "refresh": f"every {a.interval} s", "n_snapshots": n[0], "matrices": 2})
    elif stage == "count_hourly":
        n = hourly("counts", None, "count_hourly")
        save("count_hourly", ("all",), {"matrix": "pair counts", "refresh": f"every {a.interval} s", "n_snapshots": n, "matrices": 1})
    elif stage == "deep":
        s1, s2 = f"count_static_depth{a.deep}", f"typed_static_depth{a.deep}"
        predict(s1, "counts", static_top("counts", a.deep), sessions)
        save(s1, ("all",), {"matrix": "pair counts", "refresh": "none", "neighbours_per_item": a.deep, "matrices": 1})
        for name in ("general", "cartorder"):
            predict(s2, name, static_top(name, a.deep), sessions)
        save(s2, TYPED, {"matrix": "typed (I11 fixed rule)", "refresh": "none", "neighbours_per_item": a.deep, "buy2buy_neighbours_per_item": "unchanged", "matrices": 2})
print(json.dumps({s: {k: v["recall"]["total"] for k, v in S["by_k"].items()} for s, S in R["systems"].items()}, indent=1))
