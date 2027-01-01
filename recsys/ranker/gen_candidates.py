"""Candidate tables for the ranker: recs_v2.candidates (unchanged) with k candidates per list, hourly snapshots, plus the scores that only exist at snapshot time.

Three passes over the hourly snapshots: general (click list), cartorder (cart/order list and cartorder scores of the click list), general again (general scores of the
cart/order list). One parquet file per list and snapshot; finished files are uploaded to --gcs and removed locally.
Every value is computed from information older than the prediction time; the asserts in predict() check it.
"""
import argparse, glob, json, os, resource, shutil, subprocess, sys, time
import polars as pl

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "freshness"))
import recs_v2, snapgen, weights
from leakage import assert_no_leak, assign_snapshots
from recs import TYPES, WEIGHTS, evaluate
from snapshots import rank_top

ap = argparse.ArgumentParser()
ap.add_argument("--name", required=True)
ap.add_argument("--split", required=True, help="folder with test_sessions.parquet (truncated) and test_sessions_full.parquet (source of the hourly refresh)")
ap.add_argument("--train", required=True, help="training events of the matrices (time range and popularity of the last week)")
ap.add_argument("--base", required=True, help="pattern with {name}: base matrix parquet; the stats json has the same name with .json")
ap.add_argument("--base-stats", help="pattern with {name} for the stats json when it is in another folder")
ap.add_argument("--b2b", required=True)
ap.add_argument("--labels", help="test_labels.jsonl; without it no recall check (official test set)")
ap.add_argument("--clone", default=os.path.expanduser("~/data/otto/recsys-dataset"))
ap.add_argument("--out", required=True)
ap.add_argument("--gcs")
ap.add_argument("--stats", required=True)
ap.add_argument("--k", type=int, default=50)
ap.add_argument("--depth", type=int, default=50)
ap.add_argument("--min-free-gb", type=float, default=8.0)
ap.add_argument("--max-sessions", type=int)
ap.add_argument("--n-snapshots", type=int)
ap.add_argument("--extra", action="store_true", help="also write the last-item scores: with the last item, with the last 3 items, rank in the last item's neighbour list")
a = ap.parse_args()
t_run, K, POP_K, POP_HOURS, CAP = time.time(), a.k, 200, 168, 20
KS = tuple(sorted({20, 50, K}))

tr = pl.scan_parquet(a.train)
t0, t1 = tr.select(pl.col("ts").min().alias("a"), pl.col("ts").max().alias("b")).collect().row(0)
weights.TRAIN_T0, weights.TRAIN_T1, weights.SPAN = t0, t1, t1 - t0
snapgen.T0 = T0 = t1 + 1
snapgen.rank_top = lambda c, _k=a.depth: rank_top(c, k=_k)
PAIR_WEIGHT = {"general": weights.general(pl.col("ts_a")), "cartorder": weights.cartorder(pl.col("type_b"))}
SCALE = {"general": float(weights.SPAN), "cartorder": 1.0}

test = pl.read_parquet(f"{a.split}/test_sessions.parquet")
if a.max_sessions:
    test = test.join(test.select("session").unique().sort("session").head(a.max_sessions), on="session", how="semi")
assert test["ts"].min() >= T0 and test["ts"].max() < T0 + snapgen.WEEK
sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
B3 = (pl.concat([tr.filter(pl.col("ts") >= T0 - snapgen.WEEK).select("aid", "ts", "type"), pl.scan_parquet(f"{a.split}/test_sessions_full.parquet").select("aid", "ts", "type")])
        .group_by(((pl.col("ts").cast(pl.Int64) - T0) // 3600).alias("hb"), "aid", "type").agg(pl.len().cast(pl.Int64).alias("n")).collect(engine="streaming"))
BINNED = B3.group_by("hb", "aid", (pl.col("type") > 0).alias("buy")).agg(pl.col("n").sum())
b2b = pl.read_parquet(a.b2b)
b2b = b2b.select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64), pl.col("rank" if "rank" in b2b.columns else "rn").cast(pl.Int64).alias("rank")).filter(pl.col("rank") <= a.depth)

LAB = DEN = None
if a.labels:
    rows = {t: [] for t in TYPES}
    keep = set(sessions["session"].to_list()) if a.max_sessions else None
    with open(a.labels) as f:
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
    del rows
HITS = {t: dict.fromkeys(KS, 0) for t in TYPES}
TOP20, CHECK, ROWS, POPCHK = {"clicks": [], "buys": []}, [], {"clicks": 0, "buys": 0}, {"groups": 0, "min_margin_s": None}
LIST_TYPES = {"clicks": ("clicks",), "buys": ("carts", "orders")}
F32 = pl.Float32


def free_gb():
    s = os.statvfs(os.path.expanduser("~")); return s.f_bavail * s.f_frsize / 2**30


def rss():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)


def last_aggs(p):
    """Scores against the newest history items (rk 0 = last item of the truncated session): last item, last 3 items, rank in the last item's neighbour list."""
    return [pl.col("w").filter(pl.col("rk") == 0).sum().cast(F32).alias(f"{p}_last"), pl.col("w").filter(pl.col("rk") < 3).sum().cast(F32).alias(f"{p}_last3"),
            pl.col("rank").filter(pl.col("rk") == 0).min().cast(pl.Int16).alias(f"{p}_lastrank")]


def nb_feats(h, nb, p):
    """Per session and neighbour: sum and max of the weight, number of history items that list it, best neighbour rank."""
    return (h.join(nb, on="aid", how="inner").group_by("session", pl.col("aid_b").alias("cand"))
             .agg(pl.col("w").sum().cast(F32).alias(f"{p}_sum"), pl.col("w").max().cast(F32).alias(f"{p}_max"), pl.len().cast(pl.Int16).alias(f"{p}_cnt"), pl.col("rank").min().cast(pl.Int16).alias(f"{p}_minrank"),
                  *(last_aggs(p) if a.extra else [])))


def b2b_last(h):
    """buy2buy scores against the newest history items of any type (b_sum, b_max, b_cnt use the carted/ordered items only, as the rules do)."""
    return h.filter(pl.col("rk") < 3).join(b2b, on="aid", how="inner").group_by("session", pl.col("aid_b").alias("cand")).agg(last_aggs("b"))


def pop_feats(t_k):
    """Item popularity by type in the 168 hour bins before t_k. All counted events have ts < t_k."""
    hb = (t_k - T0) // 3600
    assert T0 + hb * 3600 == t_k
    w = B3.filter((pl.col("hb") >= hb - POP_HOURS) & (pl.col("hb") < hb))
    if w.height:
        assert T0 + (int(w["hb"].max()) + 1) * 3600 <= t_k
    return w.group_by(pl.col("aid").alias("cand")).agg([pl.col("n").filter(pl.col("type") == i).sum().cast(pl.Int32).alias(f"pop_{t}") for i, t in enumerate(TYPES)])


def path(lst, t_k):
    return f"{a.out}/{lst}/k{t_k}.parquet"


def predict(pas, name, snap, grp):
    if not grp.height:
        return
    assert free_gb() >= a.min_free_gb, f"free disk {free_gb():.1f} GB below {a.min_free_gb} GB"
    t_k = snap["t_k"]
    c = assert_no_leak(assign_snapshots(grp, [{"t_k": t_k, "max_t_avail": snap["max_t_avail"]}]))
    CHECK.append(c)
    assert t_k <= grp["t"].min()
    nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", (pl.col("count") / SCALE[name]).alias("w"), pl.col("rank").cast(pl.Int64))
    sub = test.join(grp.select("session"), on="session", how="semi")
    assert sub.join(grp, on="session").filter(pl.col("ts") > pl.col("t")).height == 0
    p, own, other = ("g", "clicks", "buys") if name == "general" else ("c", "buys", "clicks")
    if pas in ("general", "cartorder"):
        pop = recs_v2.popular(BINNED, (t_k - T0) // 3600, POP_HOURS, POP_K)
        kw = {"b2b": b2b} if own == "buys" else {}
        tops = [top for top, _ in recs_v2.candidates(sub, own, nb, pop[own], K, **kw)]
        cand = pl.concat(tops)
        assert cand.height == grp.height * K
        if LAB is not None:
            for t in LIST_TYPES[own]:
                g = (cand.join(LAB[t], on=["session", "cand"], how="inner").group_by("session").agg([(pl.col("rk") < k).sum().cast(pl.Int64).alias(f"h{k}") for k in KS])
                         .join(DEN[t], on="session"))
                for k in KS:
                    HITS[t][k] += int(g.select(pl.min_horizontal(f"h{k}", "d")).to_series().sum())
            TOP20[own].append(cand.filter(pl.col("rk") < 20).select("session", "cand", "rk"))
        h = recs_v2.history(sub, own)
        hb = h.filter(pl.col("brk").is_not_null())
        bf = nb_feats(hb, b2b, "b").drop(["b_minrank"] + (["b_last", "b_last3", "b_lastrank"] if a.extra else []))
        if a.extra:
            bf = bf.join(b2b_last(h), on=["session", "cand"], how="full", coalesce=True)
        out = (cand.join(h.select("session", pl.col("aid").alias("cand"), pl.col("score").cast(F32).alias("hist_score"), pl.col("rk").cast(pl.Int16).alias("hist_rk")), on=["session", "cand"], how="left")
                   .join(nb_feats(h, nb, p), on=["session", "cand"], how="left").join(bf, on=["session", "cand"], how="left").join(pop_feats(t_k), on="cand", how="left")
                   .with_columns(pl.col("rk").cast(pl.Int8), pl.lit(t_k, pl.Int32).alias("t_k")))
        pm = int((grp["t"].min() - (t_k - 1)))
        POPCHK["groups"] += 1; POPCHK["min_margin_s"] = pm if POPCHK["min_margin_s"] is None else min(POPCHK["min_margin_s"], pm)
        ROWS[own] += out.height
        out.write_parquet(path(own, t_k), compression="zstd")
    if pas in ("cartorder", "general2"):
        f = path(other, t_k)
        old = pl.read_parquet(f)
        assert old["session"].n_unique() == grp.height
        h = recs_v2.history(sub, other)
        new = old.join(nb_feats(h, nb, p), on=["session", "cand"], how="left")
        assert new.height == old.height
        new.write_parquet(f, compression="zstd")
        DONE.setdefault(other, []).append(f); COLS[other] = new.columns
        if a.gcs and len(DONE[other]) >= 24:
            flush(other)


DONE, COLS, SIZE = {}, {}, {"clicks": [0, 0], "buys": [0, 0]}


def flush(lst):
    """Upload the finished files of a list and remove them locally (keeps the free disk above the limit for k = 100)."""
    fs = DONE.get(lst, [])
    if not fs:
        return
    for attempt in (1, 2):
        try:
            if subprocess.run(["gcloud", "storage", "cp", *fs, f"{a.gcs}/{lst}/", "--quiet"], capture_output=True, timeout=1800).returncode == 0:
                break
        except subprocess.TimeoutExpired:
            pass
        assert attempt == 1, f"upload of {lst} failed twice"
    for f in fs:
        SIZE[lst][0] += 1; SIZE[lst][1] += os.path.getsize(f); os.remove(f)
    DONE[lst] = []


def upload(lst):
    if not a.gcs:
        return None
    flush(lst)
    ls = [x for x in subprocess.run(["gcloud", "storage", "ls", f"{a.gcs}/{lst}/"], capture_output=True, text=True, timeout=300).stdout.split() if x.endswith(".parquet")]
    assert len(ls) == SIZE[lst][0] and not glob.glob(f"{a.out}/{lst}/*.parquet"), f"{lst}: {len(ls)} objects in the bucket, {SIZE[lst][0]} uploaded"
    return len(ls)


for lst in ("clicks", "buys"):
    shutil.rmtree(f"{a.out}/{lst}", ignore_errors=True); os.makedirs(f"{a.out}/{lst}")
base = lambda n: a.base.format(name=n)
stats = lambda n: (a.base_stats or a.base.replace(".parquet", ".json")).format(name=n)
S = {"name": a.name, "k": K, "neighbours_per_item": a.depth, "train_ts_range": [t0, t1], "T0": T0, "sessions": sessions.height, "passes": {}, "free_disk_gb_start": round(free_gb(), 2)}
sizes, nsnap = {}, {}
for pas, name in (("general", "general"), ("cartorder", "cartorder"), ("general2", "general")):
    tp, n, prev, pending = time.time(), 0, None, sessions
    for s in snapgen.iter_snapshots(a.split, base(name), stats(name), 3600, 100, a.n_snapshots, weight=PAIR_WEIGHT[name], tmp=f"{a.out}/tmp_deltas"):
        n += 1
        if prev is not None:
            predict(pas, name, prev, pending.filter(pl.col("t") < s["t_k"]))
            pending = pending.filter(pl.col("t") >= s["t_k"])
        prev = s
        if n % 24 == 0:
            print(f"{a.name} {pas} snapshot {n}, {time.time() - t_run:.0f}s, rss {rss()} GiB, free {free_gb():.1f} GB", flush=True)
    predict(pas, name, prev, pending)
    nsnap[pas] = n
    S["passes"][pas] = {"snapshots": n, "wall_s": round(time.time() - tp)}
    done = {"cartorder": "clicks", "general2": "buys"}.get(pas)
    if done:
        fs = glob.glob(f"{a.out}/{done}/*.parquet") or DONE.get(done, [])
        cols = COLS.get(done)
        if a.gcs:
            n_up = upload(done)
            sizes[done] = {"files": SIZE[done][0], "bytes": SIZE[done][1], "rows": ROWS[done], "columns": cols, "uploaded_files": n_up}
        else:
            sizes[done] = {"files": len(fs), "bytes": sum(os.path.getsize(f) for f in fs), "rows": ROWS[done], "columns": cols, "uploaded_files": None}
        print(f"{a.name} list {done} finished: {sizes[done]['rows']} rows, {sizes[done]['bytes'] / 2**30:.2f} GiB", flush=True)

assert sum(c["sessions_checked"] for c in CHECK) == sessions.height * 3
assert ROWS["clicks"] == ROWS["buys"] == sessions.height * K
sessions.write_parquet(f"{a.out}/sessions.parquet")
if a.gcs:
    assert subprocess.run(["gcloud", "storage", "cp", f"{a.out}/sessions.parquet", f"{a.gcs}/sessions.parquet", "--quiet"], capture_output=True).returncode == 0
S.update({"tables": sizes, "gcs": a.gcs,
          "leakage_check": {"matrices": {"sessions_checked": sum(c["sessions_checked"] for c in CHECK), "violations": 0, "min_margin_s": min(c["min_margin_s"] for c in CHECK),
                                         "rule": "snapshot time t_k <= t and newest pair of the snapshot older than t (leakage.assert_no_leak), t = last event of the truncated session"},
                            "popularity": {"groups_checked": POPCHK["groups"], "min_margin_s": POPCHK["min_margin_s"], "rule": "only hour bins that end at or before t_k, and t_k <= t for every session of the group"},
                            "session_events": "no event of a truncated session is newer than its prediction time t (asserted per group)"}})
if LAB is not None:
    labels = {t: int(DEN[t]["d"].sum()) for t in TYPES}
    rec = {}
    for k in KS:
        r = {t: HITS[t][k] / labels[t] for t in TYPES}
        r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
        rec[str(k)] = {"recall": {x: round(v, 5) for x, v in r.items()}, "hits": {t: HITS[t][k] for t in TYPES}}
    S["rule_order"] = {"what": "the candidate table cut at the first 20 (and at k) in the order of the rules, no model", "labels": labels, "by_k": rec}
    if not a.max_sessions:
        lab = lambda l: pl.concat(TOP20[l]).sort(["session", "rk"]).group_by("session", maintain_order=True).agg(pl.col("cand").cast(pl.Utf8).str.join(" ").alias("labels"))
        c, b = (evaluate(lab(l), a.labels, a.clone)["hits"] for l in ("clicks", "buys"))
        hits = {"clicks": c["clicks"], "carts": b["carts"], "orders": b["orders"]}
        S["rule_order"]["official_evaluator"] = {"hits": hits, "equal_to_polars_hits": hits == rec["20"]["hits"]}
S["wall_s"] = round(time.time() - t_run); S["peak_rss_gib"] = rss(); S["free_disk_gb_end"] = round(free_gb(), 2)
json.dump(S, open(a.stats, "w"), indent=1)
print(json.dumps(S, indent=1))
