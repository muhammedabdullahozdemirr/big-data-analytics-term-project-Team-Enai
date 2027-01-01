"""Train/test split with the logic of the official testset.py (recsys-dataset/src), on parquet events (session, aid, ts, type, idx; ts in seconds).

--check <folder>: compare the result with an existing split made by the official script (local_split) and write nothing else.
"""
import argparse, json, os, random, time
import polars as pl

ap = argparse.ArgumentParser()
ap.add_argument("--events", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--days", type=int, default=7)
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--check", help="existing split folder to compare with")
ap.add_argument("--stats", required=True)
a = ap.parse_args()
t_run = time.time()
os.makedirs(a.out, exist_ok=True)
ev = pl.scan_parquet(a.events)
max_ts = ev.select(pl.col("ts").max()).collect().item()
split_ts = max_ts - a.days * 86400

first = ev.group_by("session").agg(pl.col("ts").min().alias("t0")).collect(engine="streaming")
test_ids = first.filter(pl.col("t0") > split_ts).select("session")
# train: sessions that start before the split, events up to the split, at least 2 events left
tr = ev.join(test_ids.lazy(), on="session", how="anti").filter(pl.col("ts") <= split_ts)
tr = tr.join(tr.group_by("session").len().filter(pl.col("len") >= 2).select("session"), on="session", how="semi")
tr.sink_parquet(f"{a.out}/train_sessions.parquet", compression="zstd")
tr = pl.scan_parquet(f"{a.out}/train_sessions.parquet")
items = tr.select("aid").unique().collect(engine="streaming")
# test: unknown items removed, at least 2 events left
full = ev.join(test_ids.lazy(), on="session", how="semi").collect().join(items, on="aid", how="semi")
full = full.join(full.group_by("session").len().filter(pl.col("len") >= 2).select("session"), on="session", how="semi").sort(["session", "idx"])
full = full.with_columns(pl.int_range(pl.len()).over("session").alias("pos"))

# testset.split_events: ground_truth drops the last event, split_idx = randint(1, n - 1); one draw per session in file order
n = full.group_by("session", maintain_order=True).len()
random.seed(a.seed)
cut = [random.randint(1, m - 1) for m in n["len"].to_list()]
full = full.join(n.select("session", pl.Series("cut", cut, dtype=pl.Int64)), on="session")
trunc, rest = full.filter(pl.col("pos") < pl.col("cut")), full.filter(pl.col("pos") >= pl.col("cut"))
assert trunc["ts"].max() <= max_ts and trunc.group_by("session").len().height == n.height

# labels.ground_truth: next click (a falsy aid 0 gives no label, as in the official code), all later carts, all later orders
clk = rest.filter(pl.col("type") == 0).sort(["session", "pos"]).group_by("session", maintain_order=True).agg(pl.col("aid").first().alias("clicks")).filter(pl.col("clicks") != 0)
crt = rest.filter(pl.col("type") == 1).group_by("session").agg(pl.col("aid").unique().alias("carts"))
odr = rest.filter(pl.col("type") == 2).group_by("session").agg(pl.col("aid").unique().alias("orders"))
lab = n.select("session").join(clk, on="session", how="left").join(crt, on="session", how="left").join(odr, on="session", how="left").sort("session")
with open(f"{a.out}/test_labels.jsonl", "w") as f:
    for s, c, ca, o in lab.iter_rows():
        d = {}
        if c is not None: d["clicks"] = c
        if ca: d["carts"] = ca
        if o: d["orders"] = o
        f.write(json.dumps({"session": s, "labels": d}) + "\n")
cols = ["session", "aid", "ts", "type", "idx"]
full.select(cols).write_parquet(f"{a.out}/test_sessions_full.parquet")
trunc.select(cols).write_parquet(f"{a.out}/test_sessions.parquet")

S = {"events_file": a.events, "logic": "recsys-dataset/src/testset.py: sessions starting after max_ts - days are the test week, earlier sessions are cut at the split, "
     "test items unknown to train are removed, sessions need >= 2 events, random.seed(seed) and one randint(1, n - 1) per test session in session order",
     "seed": a.seed, "days": a.days, "max_ts": max_ts, "split_ts": split_ts,
     "train": {"events": tr.select(pl.len()).collect().item(), "sessions": tr.select(pl.col("session").n_unique()).collect().item(), "items": items.height,
               "ts_range": list(tr.select(pl.col("ts").min().alias("a"), pl.col("ts").max().alias("b")).collect().row(0))},
     "test": {"sessions": n.height, "events_full": full.height, "events_truncated": trunc.height, "ts_range_full": [int(full["ts"].min()), int(full["ts"].max())],
              "sessions_with_label": {"clicks": clk.height, "carts": crt.height, "orders": odr.height},
              "labels": {"clicks": clk.height, "carts": int(crt["carts"].list.len().sum()), "orders": int(odr["orders"].list.len().sum())}},
     "wall_s": round(time.time() - t_run)}

if a.check:
    C, key = {}, ["session", "aid", "ts", "type"]
    for f in ("train_sessions", "test_sessions_full", "test_sessions"):
        old, new = pl.scan_parquet(f"{a.check}/{f}.parquet"), pl.scan_parquet(f"{a.out}/{f}.parquet")
        st = lambda d: d.select(pl.len().alias("events"), pl.col("session").n_unique().alias("sessions"), pl.col("aid").cast(pl.Int64).sum().alias("aid_sum"), pl.col("ts").cast(pl.Int64).sum().alias("ts_sum")).collect(engine="streaming").row(0, named=True)
        so, sn = st(old), st(new)
        C[f] = {"existing": so, "rebuilt": sn, "equal_counts_and_sums": so == sn}
        if f != "train_sessions":
            C[f]["rows_equal"] = old.select(key).sort(key).collect().equals(new.select(key).sort(key).collect())
    same = total = 0
    with open(f"{a.check}/test_labels.jsonl") as f1, open(f"{a.out}/test_labels.jsonl") as f2:
        for l1, l2 in zip(f1, f2):
            d1, d2 = json.loads(l1), json.loads(l2)
            norm = lambda d: (d["session"], d["labels"].get("clicks"), sorted(d["labels"].get("carts", [])), sorted(d["labels"].get("orders", [])))
            total += 1; same += norm(d1) == norm(d2)
    C["test_labels"] = {"lines_compared": total, "lines_equal": same}
    S["check_against"] = a.check; S["check"] = C
json.dump(S, open(a.stats, "w"), indent=1)
print(json.dumps(S, indent=1))
