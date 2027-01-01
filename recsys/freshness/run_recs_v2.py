import argparse, json, os, resource, time
import polars as pl
import snapgen
from leakage import assert_no_leak, assign_snapshots
from recs import TYPES, WEIGHTS, evaluate
from recs_v2 import LONG, candidates, popular
from snapgen import STEP, T0, WEEK
from snapshots import rank_top
from weights import PAIR_WEIGHT, SPAN

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
KS, CAP, POP_HOURS, LAST, WINDOW = (20, 50, 100, 200), 20, 168, 30, 86400
K = max(KS)
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base-dir", required=True, help="folder with base_general and base_cartorder 100pct.parquet")
ap.add_argument("--stats-dir", default=RES)
ap.add_argument("--topk", required=True, help="folder with topk_buy2buy of the batch job")
ap.add_argument("--clone", default=os.path.expanduser("~/data/otto/recsys-dataset"))
ap.add_argument("--cache", default=os.path.expanduser("~/data/otto/freshness_out"))
ap.add_argument("--out", required=True)
ap.add_argument("--stages", nargs="+", default=["static20", "static50", "hourly20", "hourly50"])
ap.add_argument("--interval", type=int, default=3600)
ap.add_argument("--max-sessions", type=int, help="smoke test: only the first sessions by id")
ap.add_argument("--n-snapshots", type=int)
a = ap.parse_args()
assert a.interval % 3600 == 0
SCALE = {"general": float(SPAN), "cartorder": 1.0}
t_run = time.time()

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
if a.max_sessions:
    test = test.join(test.select("session").unique().sort("session").head(a.max_sessions), on="session", how="semi")
sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
ev7 = pl.concat([pl.scan_parquet(f"{a.split}/train_sessions.parquet").filter(pl.col("ts") >= T0 - WEEK).select("aid", "ts", "type"),
                 pl.scan_parquet(f"{a.split}/test_sessions_full.parquet").select("aid", "ts", "type")])
BINNED = (ev7.group_by(((pl.col("ts").cast(pl.Int64) - T0) // 3600).alias("hb"), "aid", (pl.col("type") > 0).alias("buy")).agg(pl.len().cast(pl.Int64).alias("n"))
             .collect(engine="streaming"))
POPS = {}


def pop_at(t_k):
    """Popular items of the 7 days before t_k (events with ts < t_k only)."""
    if t_k not in POPS:
        POPS[t_k] = popular(BINNED, (t_k - T0) // 3600, POP_HOURS, K)
    return POPS[t_k]


def b2b_table(depth):
    """buy2buy neighbours; depth 20 is the batch job's table, deeper tables are rebuilt with the same rule and checked against it."""
    batch = pl.read_parquet(f"{a.topk}/topk_buy2buy/*.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64), pl.col("rn").cast(pl.Int64).alias("rank"))
    if depth <= 20:
        return batch.filter(pl.col("rank") <= depth), {"source": "batch job table"}
    path = f"{a.cache}/topk_buy2buy_local_k{depth}.parquet"
    if not os.path.exists(path):
        lf, parts = pl.scan_parquet(f"{a.split}/train_sessions.parquet"), []
        for b in range(20):
            ev = lf.filter(pl.col("session") % 20 == b).collect()
            last = (ev.sort(["session", "ts", "idx"], descending=[False, True, True]).with_columns(pl.int_range(pl.len()).over("session").alias("r"))
                      .filter((pl.col("r") < LAST) & (pl.col("type") > 0)).select("session", "aid", "ts"))
            parts.append(last.join(last, on="session", suffix="_b").filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
                             .group_by("aid", "aid_b").len())
        c = pl.concat(parts).group_by("aid", "aid_b").agg(pl.col("len").sum().cast(pl.Int64).alias("w"))
        (c.sort(["aid", "w", "aid_b"], descending=[False, True, False]).with_columns((pl.int_range(pl.len()).over("aid") + 1).cast(pl.Int64).alias("rank"))
          .filter(pl.col("rank") <= depth).write_parquet(path))
    t = pl.read_parquet(path).select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64), "rank")
    same = t.filter(pl.col("rank") <= 20).sort(["aid", "rank"]).equals(batch.sort(["aid", "rank"]))
    assert same, "local buy2buy differs from the batch table in the first 20 neighbours"
    return t, {"source": "rebuilt locally with the batch rule", "rows": t.height, "first_20_equal_to_batch_table": same}


rows = {t: [] for t in TYPES}
keep = set(sessions["session"].to_list()) if a.max_sessions else None
with open(f"{a.split}/test_labels.jsonl") as f:
    for line in f:
        d = json.loads(line); s, l = d["session"], d["labels"]
        if keep is not None and s not in keep:
            continue
        if l.get("clicks") is not None:
            rows["clicks"].append((s, l["clicks"]))
        for t in ("carts", "orders"):
            rows[t].extend((s, x) for x in set(l.get(t, [])))
LAB = {t: pl.DataFrame(rows[t], schema={"session": pl.Int32, "cand": pl.Int32}, orient="row") for t in TYPES}
DEN = {t: LAB[t].group_by("session").agg(pl.len().clip(upper_bound=CAP).cast(pl.Int64).alias("d")) for t in TYPES}
LABELS = {t: int(DEN[t]["d"].sum()) for t in TYPES}
del rows

ACC, POOL, CHECK, TOP20, LONGHITS = {}, {}, {}, {}, {}
LONG_IDS = test.group_by("session").agg(pl.col("aid").n_unique().alias("u")).filter(pl.col("u") >= LONG).select("session")

# name -> (single list for all types, options of recs_v2.candidates, use buy2buy)
FULL = (False, {}, True)
ABLATIONS = {"no_history_scoring": (False, {"hist_score": False}, True), "single_list": (True, {}, True), "no_buy2buy": (False, {}, False),
             "neighbours_by_weight": (False, {"nb_score": "weight"}, True)}


def run_list(system, lst, types, sub, nb, pop, kind, b2b=None, **kw):
    pk = POOL.setdefault((system, lst), {"sessions": 0, "sum": 0, **{f"ge{k}": 0 for k in KS}})
    for top, pool in candidates(sub, kind, nb, pop, K, b2b=b2b, **kw):
        assert top.height == pool.height * K
        pk["sessions"] += pool.height; pk["sum"] += int(pool["len"].sum())
        for k in KS:
            pk[f"ge{k}"] += pool.filter(pl.col("len") >= k).height
        if system in TOP20:
            TOP20[system].setdefault(lst, []).append(top.filter(pl.col("rk") < 20))
        for t in types:
            g = (top.join(LAB[t], on=["session", "cand"], how="inner").group_by("session").agg([(pl.col("rk") < k).sum().cast(pl.Int64).alias(f"h{k}") for k in KS])
                    .join(DEN[t], on="session").with_columns([pl.min_horizontal(f"h{k}", "d").alias(f"h{k}") for k in KS]))
            acc = ACC.setdefault((system, t), dict.fromkeys(KS, 0))
            lh = LONGHITS.setdefault((system, t), 0)
            LONGHITS[(system, t)] = lh + int(g.join(LONG_IDS, on="session", how="semi")["h20"].sum())
            for k in KS:
                acc[k] += int(g[f"h{k}"].sum())


def predict(system, name, snap, grp, b2b, cfg=FULL):
    if not grp.height:
        return
    single, kw, use_b2b = cfg
    if single and name != "general":
        return
    CHECK.setdefault(system, []).append(assert_no_leak(assign_snapshots(grp, [{"t_k": snap["t_k"], "max_t_avail": snap["max_t_avail"]}])))
    pop = pop_at(snap["t_k"])
    nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", (pl.col("count") / SCALE[name]).alias("w"), pl.col("rank").cast(pl.Int64))
    sub = test.join(grp.select("session"), on="session", how="semi")
    if name == "general":
        run_list(system, "clicks", TYPES if single else ("clicks",), sub, nb, pop["clicks"], "clicks", **kw)
    else:
        run_list(system, "buys", ("carts", "orders"), sub, nb, pop["buys"], "buys", b2b=b2b if use_b2b else None, **kw)


def base_of(name):
    return f"{a.base_dir}/base_{name}_100pct.parquet", f"{a.stats_dir}/base_{name}_100pct.json"


def static_top(name, depth):
    path, stats = base_of(name)
    base = pl.scan_parquet(path)
    hi = base.select(pl.col("aid_a").max()).collect().item() + 1
    top = pl.concat([rank_top(base.filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + STEP)).collect(), k=depth) for lo in range(0, hi, STEP)])
    return {"t_k": T0, "max_t_avail": json.load(open(stats))["max_t_avail"], "top": top}


def recall(hits, labels):
    r = {t: hits[t] / labels[t] for t in TYPES}
    r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
    return {x: round(v, 5) for x, v in r.items()}


R = json.load(open(a.out)) if os.path.exists(a.out) else {}
R.update({"what": "Candidate ReRank rules (recs_v2.py) on the unchanged matrices: Recall@20 and the recall ceiling at 50, 100 and 200 candidates",
          "eval_sessions": sessions.height, "k": list(KS), "pair_rule": "sliding", "matrices": "general (time weighted) for the click list, cartorder (type weighted) and buy2buy for the cart/order list",
          "metric": "hits in the first k candidates / official Recall@20 denominator; hits of one session are capped at that denominator, so k=20 is the official Recall@20",
          "baseline_final_system_recall20": json.load(open(f"{RES}/final_typed_hourly_100pct.json"))["fresh"]["recall20"],
          "popularity": "list fill = most frequent items (clicks for the click list, carts+orders for the cart/order list) in the 7 days before the snapshot time t_k, events with ts < t_k only. "
                        "The notebook fills with the test week's own top items, so these scores are not directly comparable with the notebook's",
          "rules": {"history": "all events of the session; weight 2^linspace(lo, 1, n) - 1 (lo 0.1 click list, 0.5 cart/order list, as in the notebook) x type weight (click 1, cart 6, order 3)",
                    "long_session": f">= {LONG} distinct items: list = scored history (+0.1 per buy2buy occurrence in the cart/order list)",
                    "short_session": "history newest first, then neighbours ordered by the number of history items that list them, ties by first appearance",
                    "k_above_20": "the same order continued: scored history, neighbours, popular items"},
          "differences_from_notebook": ["popularity window (see popularity)", "the notebook keeps only the 20 most common neighbours before removing history items; here history items are removed first",
                                        "popular items already in the list are skipped", "neighbour depth 20 and 50 for all three matrices (notebook: 20 / 15 / 15)"]})
R.setdefault("systems", {}); R.setdefault("buy2buy", {}); R.setdefault("decisions", [])


def save(system, lists_used, extra, n_matrices=2):
    c = CHECK[system]
    assert sum(x["sessions_checked"] for x in c) == sessions.height * n_matrices
    by_k = {str(k): {"recall": recall({t: ACC[(system, t)][k] for t in TYPES}, LABELS), "hits": {t: ACC[(system, t)][k] for t in TYPES}} for k in KS}
    S = {**extra, "leakage_check": {"sessions_checked": sum(x["sessions_checked"] for x in c), "violations": 0, "min_margin_s": min(x["min_margin_s"] for x in c)},
         "labels": LABELS, "by_k": by_k, "hits20_in_long_sessions": {t: LONGHITS[(system, t)] for t in TYPES},
         "pool_before_popularity_fill": {l: {"mean_candidates": round(POOL[(system, l)]["sum"] / POOL[(system, l)]["sessions"], 2),
                                             **{f"share_sessions_with_at_least_{k}": round(POOL[(system, l)][f"ge{k}"] / POOL[(system, l)]["sessions"], 4) for k in KS}} for l in lists_used}}
    if system in TOP20:
        lab = lambda l: pl.concat(TOP20[system][l]).sort(["session", "rk"]).group_by("session", maintain_order=True).agg(pl.col("cand").cast(pl.Utf8).str.join(" ").alias("labels"))
        if not a.max_sessions:
            c, b = (evaluate(lab(l), f"{a.split}/test_labels.jsonl", a.clone)["hits"] for l in ("clicks", "buys"))
            hits = {"clicks": c["clicks"], "carts": b["carts"], "orders": b["orders"]}
            S["official_evaluator_check"] = {"hits": hits, "equal_to_polars_hits": hits == by_k["20"]["hits"]}
            assert hits == by_k["20"]["hits"], "official evaluator and Polars evaluation disagree"
        del TOP20[system]
    R["systems"][system] = S
    R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
    json.dump(R, open(a.out, "w"), indent=1)
    print(system, {k: v["recall"] for k, v in by_k.items()}, f"{time.time() - t_run:.0f}s", flush=True)


for stage in a.stages:
    depth = int(stage[-2:])
    b2b, info = b2b_table(depth)
    R["buy2buy"][f"depth{depth}"] = info
    if stage.startswith("static"):
        full = f"v2_static_d{depth}"
        if depth == 20:
            TOP20[full] = {}
        runs = {full: FULL, **({f"abl_static_d20_{n}": c for n, c in ABLATIONS.items()} if depth == 20 else {})}
        for name in ("general", "cartorder"):
            snap = static_top(name, depth)
            for system, cfg in runs.items():
                predict(system, name, snap, sessions, b2b, cfg)
                print(stage, name, system, f"{time.time() - t_run:.0f}s", flush=True)
            del snap
        for system, cfg in runs.items():
            lists_used = ("clicks",) if cfg[0] else ("clicks", "buys")
            save(system, lists_used, {"refresh": "none", "neighbours_per_item": depth, "single_list": cfg[0], "options": cfg[1], "buy2buy": cfg[2],
                                      "popularity_window": [T0 - WEEK, T0 - 1]}, n_matrices=1 if cfg[0] else 2)
    else:
        system = f"v2_hourly_d{depth}"
        snapgen.rank_top = lambda c, _k=depth: rank_top(c, k=_k)  # snapgen keeps the top 20 per item; here the same refresh keeps `depth`
        n = 0
        for name in ("general", "cartorder"):
            path, stats = base_of(name)
            n, prev, pending = 0, None, sessions
            for s in snapgen.iter_snapshots(a.split, path, stats, a.interval, 100, a.n_snapshots, weight=PAIR_WEIGHT[name]):
                n += 1
                if prev is not None:
                    predict(system, name, prev, pending.filter(pl.col("t") < s["t_k"]), b2b)
                    pending = pending.filter(pl.col("t") >= s["t_k"])
                prev = s
                if n % 24 == 0:
                    print(f"{system} {name} snapshot {n}, {time.time() - t_run:.0f}s, rss {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30:.2f} GiB", flush=True)
            predict(system, name, prev, pending, b2b)
        snapgen.rank_top = rank_top
        save(system, ("clicks", "buys"), {"refresh": f"every {a.interval} s", "n_snapshots": n, "neighbours_per_item": depth, "single_list": False, "options": {}, "buy2buy": True,
                                          "popularity_window": "the 168 hours before each snapshot time"})
print(json.dumps({s: {k: v["recall"]["total"] for k, v in S["by_k"].items()} for s, S in R["systems"].items()}, indent=1))
