import argparse, json, os, resource, shutil, time
import polars as pl
import recs_v2, snapgen, weights
from leakage import assert_no_leak, assign_snapshots
from recs import N_REC, TYPES, popularity, recommend
from sliding import pair_counts
from snapshots import rank_top

KEY, NAMES, WINDOW, LAST = ["aid_a", "aid_b"], ("general", "cartorder"), 86400, 30
D = os.path.expanduser("~/data/otto")
ap = argparse.ArgumentParser()
ap.add_argument("--train", default=f"{D}/train.parquet", help="all training events (session, aid, ts, type, idx)")
ap.add_argument("--test", default=f"{D}/test.parquet", help="truncated test sessions to predict")
ap.add_argument("--work", default=f"{D}/kaggle")
ap.add_argument("--out-json", required=True)
ap.add_argument("--stages", nargs="+", default=["build", "predict"])
ap.add_argument("--step", type=int, default=200_000, help="aid_a range per merge partition")
ap.add_argument("--parts-per-pass", type=int, default=2, help="merge partitions staged on disk at once")
ap.add_argument("--buckets", type=int, default=200, help="session buckets of the train; more buckets, less memory")
ap.add_argument("--merge-splits", type=int, default=4, help="a merge partition is aggregated in this many aid_a sub-ranges")
ap.add_argument("--interval", type=int, default=3600)
ap.add_argument("--depth", type=int, default=20, help="neighbours kept per item in the matrices and in buy2buy")
ap.add_argument("--recs", choices=["v1", "v2"], default="v1", help="v1: recs.py (first submission); v2: recs_v2.py rules")
ap.add_argument("--tag", default="", help="suffix of the files written to --work and of the keys in --out-json, e.g. _v2")
ap.add_argument("--validate", help="folder with base_general_100pct.parquet, base_cartorder_100pct.parquet (same train): compare partition 0 and stop")
ap.add_argument("--validate-b2b", help="topk_buy2buy folder of the batch job on the same train")
ap.add_argument("--validate-keys", help="test events used for the delta keys in --validate (default: --test)")
a = ap.parse_args()

t_run = time.time()
train = pl.scan_parquet(a.train)
st = train.select(pl.len().alias("events"), pl.col("session").n_unique().alias("sessions"), pl.col("ts").min().alias("t0"), pl.col("ts").max().alias("t1"),
                  pl.col("aid").max().alias("max_aid")).collect(engine="streaming").row(0, named=True)
# the weight formulas of weights.py and the snapshot grid of snapgen.py read these module constants; here they follow the given train instead of the local split
weights.TRAIN_T0, weights.TRAIN_T1, weights.SPAN = st["t0"], st["t1"], st["t1"] - st["t0"]
snapgen.T0 = st["t1"] + 1
PAIR_WEIGHT = {"general": weights.general(pl.col("ts_a")), "cartorder": weights.cartorder(pl.col("type_b"))}
SCALE = {"general": float(weights.SPAN), "cartorder": 1.0}
os.makedirs(a.work, exist_ok=True)


def rss():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)


def free_gb():
    s = os.statvfs(os.path.expanduser("~")); return round(s.f_bavail * s.f_frsize / 2**30, 2)


def delta_keys(path):
    """Pairs (aid_a, aid_b) that occur in the test events, staged on disk per aid_a range. Returns the number of distinct pairs."""
    ev, out, n = pl.scan_parquet(path), f"{a.work}/tmp_keys", 0
    shutil.rmtree(out, ignore_errors=True)
    for b in range(100):
        c = pair_counts(ev.filter((pl.col("session") // 100) % 100 == b).collect()).select(KEY)
        for (p,), part in c.with_columns((pl.col("aid_a") // a.step).alias("p")).partition_by("p", as_dict=True, include_key=False).items():
            os.makedirs(f"{out}/p{p:03d}", exist_ok=True)
            part.write_parquet(f"{out}/p{p:03d}/b{b}.parquet")
    for p in sorted(os.listdir(out)):
        k = pl.read_parquet(f"{out}/{p}/*.parquet").unique()
        n += k.height
        k.write_parquet(f"{out}/{p}.parquet")
        shutil.rmtree(f"{out}/{p}")
    print(f"test-week keys {n}, {time.time() - t_run:6.0f}s, peak rss {rss()} GiB", flush=True)
    return n


def keys_of(p):
    f = f"{a.work}/tmp_keys/p{p:03d}.parquet"
    return pl.read_parquet(f) if os.path.exists(f) else pl.DataFrame(schema={"aid_a": pl.Int32, "aid_b": pl.Int32})


def buy2buy(lf):
    """Same rule as progress/scripts/recall_job.py: last 30 events of a session, pairs of two cart/order events within 24 h, top 20 by count."""
    parts = []
    for b in range(20):
        ev = lf.filter(pl.col("session") % 20 == b).collect()
        last = (ev.sort(["session", "ts", "idx"], descending=[False, True, True]).with_columns(pl.int_range(pl.len()).over("session").alias("r"))
                  .filter((pl.col("r") < LAST) & (pl.col("type") > 0)).select("session", "aid", "ts"))
        parts.append(last.join(last, on="session", suffix="_b").filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
                         .group_by("aid", "aid_b").len())
    c = pl.concat(parts).group_by("aid", "aid_b").agg(pl.col("len").sum().cast(pl.Int64).alias("w"))
    return (c.sort(["aid", "w", "aid_b"], descending=[False, True, False]).with_columns((pl.int_range(pl.len()).over("aid") + 1).cast(pl.Int32).alias("rn"))
             .filter(pl.col("rn") <= a.depth))


def build(parts_only=None):
    """Sliding-rule weighted counts of the whole train, merged per aid_a range. Keeps per matrix only what the snapshots can use:
    each item's top 20 and the base counts of pairs that also occur in the test week (keys). Returns stats and the partition files."""
    tmp = f"{a.work}/tmp_build"
    shutil.rmtree(tmp, ignore_errors=True)
    nparts = st["max_aid"] // a.step + 1
    todo = list(range(nparts)) if parts_only is None else parts_only
    raw, distinct, sums, kept, low = 0, 0, dict.fromkeys(NAMES, 0), dict.fromkeys(NAMES, 0), free_gb()
    for g in range(0, len(todo), a.parts_per_pass):
        ps = todo[g:g + a.parts_per_pass]
        for b in range(a.buckets):
            c = weighted_counts_part(train.filter((pl.col("session") % a.buckets) == b).collect(), ps)
            raw += int(c["n"].sum())
            for (p,), part in c.drop("n").with_columns((pl.col("aid_a") // a.step).alias("p")).partition_by("p", as_dict=True, include_key=False).items():
                os.makedirs(f"{tmp}/p{p:03d}", exist_ok=True)
                part.write_parquet(f"{tmp}/p{p:03d}/b{b}.parquet")
            if b % 20 == 19:
                print(f"pass {ps} bucket {b}, {time.time() - t_run:6.0f}s, peak rss {rss()} GiB", flush=True)
        low = min(low, free_gb())
        for p in ps:
            kp, keep, sub = keys_of(p), {n: [] for n in NAMES}, a.step // a.merge_splits
            for lo in range(p * a.step, (p + 1) * a.step, sub):
                c = (pl.scan_parquet(f"{tmp}/p{p:03d}/*.parquet").filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + sub)).collect()
                       .group_by(KEY).agg(pl.col(*NAMES).sum()))
                distinct += c.height
                for n in NAMES:
                    sums[n] += int(c[n].sum())
                    cn = c.select(*KEY, pl.col(n).alias("count"))
                    keep[n].append(pl.concat([rank_top(cn, k=a.depth).select(*KEY, "count"), cn.join(kp, on=KEY, how="inner").select(*KEY, pl.col("count").cast(pl.Int64))]).unique(subset=KEY))
                del c
            for n in NAMES:
                k = pl.concat(keep[n]).sort(KEY)
                kept[n] += k.height
                k.write_parquet(f"{tmp}/{n}_p{p:03d}.parquet")
            shutil.rmtree(f"{tmp}/p{p:03d}")
            print(f"partition {p} merged, {time.time() - t_run:6.0f}s, peak rss {rss()} GiB, free {free_gb()} GB", flush=True)
    return {"raw_pairs": raw, "distinct_pairs": distinct, "sum_weight": sums, "rows_kept": kept, "min_free_disk_gb_during_build": low}, tmp, todo


def weighted_counts_part(events, ps):
    lo, hi = min(ps) * a.step, (max(ps) + 1) * a.step
    return weights.weighted_counts(events).filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < hi))


R = json.load(open(a.out_json)) if os.path.exists(a.out_json) else {}

if a.validate:
    n_keys = delta_keys(a.validate_keys or a.test)
    info, tmp, todo = build(parts_only=[0])
    V = {"what": "builder of kaggle_prep.py run on the local train, aid_a range 0 only, against the existing base files", "train": os.path.basename(a.train), "aid_a_below": a.step}
    kp, sub = keys_of(0), a.step // 8
    for n in NAMES:
        new, v = pl.read_parquet(f"{tmp}/{n}_p000.parquet"), {"top20_rows": 0, "top20_equal": True, "test_week_key_rows": 0, "test_week_key_rows_equal": True}
        for lo in range(0, a.step, sub):
            rng = (pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + sub)
            old, nw = pl.scan_parquet(f"{a.validate}/base_{n}_100pct.parquet").filter(rng).collect(), new.filter(rng)
            t_old, k_old = rank_top(old), old.join(kp, on=KEY, how="inner").sort(KEY).select(*KEY, pl.col("count").cast(pl.Int64))
            v["top20_rows"] += t_old.height; v["test_week_key_rows"] += k_old.height
            v["top20_equal"] &= t_old.equals(rank_top(nw)); v["test_week_key_rows_equal"] &= k_old.equals(nw.join(kp, on=KEY, how="inner").sort(KEY))
            del old
        V[n] = v
    if a.validate_b2b:
        old = pl.read_parquet(f"{a.validate_b2b}/*.parquet").sort(["aid", "rn"]).select("aid", "aid_b", pl.col("w").cast(pl.Int64), pl.col("rn").cast(pl.Int32))
        new = buy2buy(train).sort(["aid", "rn"]).select("aid", "aid_b", "w", "rn")
        V["buy2buy"] = {"rows_batch_job": old.height, "rows_local": new.height, "equal": old.equals(new)}
    shutil.rmtree(tmp, ignore_errors=True); shutil.rmtree(f"{a.work}/tmp_keys", ignore_errors=True)
    R["builder_check_on_local_split"] = V
    json.dump(R, open(a.out_json, "w"), indent=1); print(json.dumps(V, indent=1))
    raise SystemExit(0)

test = pl.read_parquet(a.test)
assert test["ts"].min() >= snapgen.T0 and test["ts"].max() < snapgen.T0 + snapgen.WEEK
split = f"{a.work}/split"
os.makedirs(split, exist_ok=True)
if not os.path.exists(f"{split}/test_sessions_full.parquet"):
    os.symlink(os.path.abspath(a.test), f"{split}/test_sessions_full.parquet")

if "build" in a.stages:
    f0 = free_gb()
    n_keys = delta_keys(a.test)
    info, tmp, todo = build()
    B = {"train": {"file": os.path.basename(a.train), "events": st["events"], "sessions": st["sessions"], "ts_range": [st["t0"], st["t1"]]},
         "pair_rule": "sliding", "matrices": {}, "test_week_pair_keys": n_keys, **{k: v for k, v in info.items() if k not in ("sum_weight", "rows_kept")},
         "free_disk_gb_before": f0}
    for n in NAMES:
        out = f"{a.work}/base_{n}_100pct{a.tag}.parquet"
        pl.concat([pl.scan_parquet(f"{tmp}/{n}_p{p:03d}.parquet") for p in todo]).sink_parquet(out, compression="zstd")
        S = {"file": os.path.basename(out), "sample": "session % 100 < 100", "pair_rule": "sliding", "weight": n, "max_t_avail": st["t1"],
             "content": f"per item the top {a.depth} pairs plus every pair that also occurs in the test week; enough for the snapshots, not the full matrix",
             "rows": info["rows_kept"][n], "sum_weight_full_matrix": info["sum_weight"][n], "size_bytes": os.path.getsize(out)}
        json.dump(S, open(f"{a.work}/base_{n}_100pct{a.tag}.json", "w"), indent=1)
        B["matrices"][n] = S
    shutil.rmtree(tmp, ignore_errors=True); shutil.rmtree(f"{a.work}/tmp_keys", ignore_errors=True)
    b2b = buy2buy(train)
    b2b.write_parquet(f"{a.work}/topk_buy2buy{a.tag}.parquet")
    B["neighbours_per_item"] = a.depth
    B["buy2buy"] = {"rows": b2b.height, "items": b2b["aid"].n_unique(), "rule": "progress/scripts/recall_job.py buy2buy, rebuilt locally on the full train"}
    B["free_disk_gb_after"] = free_gb(); B["build_wall_s"] = round(time.time() - t_run)
    R["build" + a.tag] = B
    json.dump(R, open(a.out_json, "w"), indent=1); print(json.dumps(B, indent=1), flush=True)

if "predict" in a.stages:
    sessions = test.group_by("session").agg(pl.col("ts").max().alias("t")).sort("t")
    pop = popularity(train)
    b2b = pl.read_parquet(f"{a.work}/topk_buy2buy{a.tag}.parquet").select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64), pl.col("rn").cast(pl.Int64).alias("rank"))
    if a.depth != 20:
        snapgen.rank_top = lambda c: rank_top(c, k=a.depth)
    if a.recs == "v2":
        # popularity of the 7 days before each snapshot time: train events and the test events older than the snapshot
        binned = (pl.concat([train.filter(pl.col("ts") >= snapgen.T0 - snapgen.WEEK).select("aid", "ts", "type"), test.lazy().select("aid", "ts", "type")])
                    .group_by(((pl.col("ts").cast(pl.Int64) - snapgen.T0) // 3600).alias("hb"), "aid", (pl.col("type") > 0).alias("buy")).agg(pl.len().cast(pl.Int64).alias("n"))
                    .collect(engine="streaming"))
        pops = {}
    LISTS = {"general": {"clicks": lambda sub, nb: recommend(sub, nb, pop)},
             "cartorder": {"carts": lambda sub, nb: recommend(sub, nb, pop), "orders": lambda sub, nb: recommend(sub, nb, pop, nb_buy=b2b)}}
    preds, checks, nsnap, used = {}, [], {}, {}

    def predict(name, snap, grp):
        if not grp.height:
            return
        checks.append(assert_no_leak(assign_snapshots(grp, [{"t_k": snap["t_k"], "max_t_avail": snap["max_t_avail"]}])))
        used[name] = used.get(name, 0) + 1
        nb = snap["top"].select(pl.col("aid_a").alias("aid"), "aid_b", (pl.col("count") / SCALE[name]).alias("w"), pl.col("rank").cast(pl.Int64))
        sub = test.join(grp.select("session"), on="session", how="semi")
        if a.recs == "v2":
            if snap["t_k"] not in pops:
                pops[snap["t_k"]] = recs_v2.popular(binned, (snap["t_k"] - snapgen.T0) // 3600, 168, 200)
            pop2 = pops[snap["t_k"]]
            if name == "general":
                preds.setdefault("clicks", []).append(recs_v2.recommend(sub, "clicks", nb, pop2["clicks"]))
            else:
                p = recs_v2.recommend(sub, "buys", nb, pop2["buys"], b2b=b2b)
                preds.setdefault("carts", []).append(p); preds.setdefault("orders", []).append(p)
            return
        for lst, fn in LISTS[name].items():
            preds.setdefault(lst, []).append(fn(sub, nb))

    for name in NAMES:
        n, prev, pending = 0, None, sessions
        for s in snapgen.iter_snapshots(split, f"{a.work}/base_{name}_100pct{a.tag}.parquet", f"{a.work}/base_{name}_100pct{a.tag}.json", a.interval, 100,
                                        weight=PAIR_WEIGHT[name], tmp=f"{a.work}/tmp_deltas"):
            n += 1
            if prev is not None:
                predict(name, prev, pending.filter(pl.col("t") < s["t_k"]))
                pending = pending.filter(pl.col("t") >= s["t_k"])
            prev = s
            print(f"{name} snapshot {n}: {s['t_k']}", flush=True)
        predict(name, prev, pending)
        nsnap[name] = n
    assert sum(c["sessions_checked"] for c in checks) == sessions.height * len(NAMES)
    out, rows = f"{a.work}/submission{a.tag}.csv", []
    for i, t in enumerate(TYPES):
        p = pl.concat(preds[t])
        assert p.height == sessions.height == p["session"].n_unique()
        lens = p.select(pl.col("labels").str.split(" ").alias("l")).select(pl.col("l").list.len().alias("n"), pl.col("l").list.n_unique().alias("u"))
        assert lens["n"].min() == lens["n"].max() == N_REC and lens["u"].min() == N_REC
        rows.append(p.select("session", pl.lit(i).alias("o"), (pl.col("session").cast(pl.Utf8) + "_" + t).alias("session_type"), "labels"))
    sub = pl.concat(rows).sort(["session", "o"]).select("session_type", "labels")
    sub.write_csv(out)
    with open(out) as f:
        head = [next(f).rstrip("\n") for _ in range(4)]
    R["predict" + a.tag] = {"recs": a.recs, "neighbours_per_item": a.depth, "system": ("typed matrices (I11 fixed rule)" if a.recs == "v1" else "recs_v2 rules on the general, cartorder and buy2buy matrices; popularity of the 7 days before each snapshot time")
                              + ", sliding rule, refreshed every hour with the pairs of the truncated test sessions that are older than the prediction time",
                    "difference_from_local_evaluation": "locally the refresh reads the untruncated test-week sessions (test_sessions_full.parquet); the official test set only has the truncated sessions, so the refresh sees fewer pairs",
                    "interval_s": a.interval, "snapshots": nsnap, "snapshots_used": used, "test_sessions": sessions.height, "test_events": test.height, "test_ts_range": [int(test["ts"].min()), int(test["ts"].max())],
                    "leakage_check": {"sessions_checked": sum(c["sessions_checked"] for c in checks), "violations": 0, "min_margin_s": min(c["min_margin_s"] for c in checks)},
                    "submission": {"file": out, "rows": sub.height, "expected_rows": 3 * sessions.height, "header": head[0], "first_rows": [h[:60] for h in head[1:]],
                                   "labels_per_row": N_REC, "duplicate_labels_in_a_row": 0, "size_bytes": os.path.getsize(out)},
                    "free_disk_gb_after": free_gb()}
    assert sub.height == 3 * sessions.height and head[0] == "session_type,labels"
    R["peak_rss_gib"] = rss()
    json.dump(R, open(a.out_json, "w"), indent=1); print(json.dumps(R["predict" + a.tag], indent=1))
