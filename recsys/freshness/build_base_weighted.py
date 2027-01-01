import argparse, json, os, resource, shutil, time
import polars as pl
from weights import TRAIN_T0, TRAIN_T1, weighted_counts

NAMES = ("general", "cartorder")
ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--out-dir", required=True, help="writes base_<name>_<pct>pct.parquet (aid_a, aid_b, count) for general and cartorder")
ap.add_argument("--stats-dir", required=True)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--tmp", default=os.path.expanduser("~/data/otto/freshness_tmp/base_weighted"))
ap.add_argument("--step", type=int, default=250_000, help="aid_a range per merge partition; lower it for larger samples")
a = ap.parse_args()

t0 = time.time()
train = pl.scan_parquet(f"{a.split}/train_sessions.parquet")
assert train.select(pl.col("ts").min().alias("a"), pl.col("ts").max().alias("b")).collect().row(0) == (TRAIN_T0, TRAIN_T1)
train = train.filter((pl.col("session") % 100) < a.pct)
st = train.select(pl.len().alias("events"), pl.col("session").n_unique().alias("sessions"), pl.col("ts").max().alias("max_ts")).collect(engine="streaming").row(0, named=True)
shutil.rmtree(a.tmp, ignore_errors=True)
raw = 0
for b in range(a.pct):
    c = weighted_counts(train.filter((pl.col("session") % 100) == b).collect())
    raw += int(c["n"].sum())
    for (p,), part in c.drop("n").with_columns((pl.col("aid_a") // a.step).alias("p")).partition_by("p", as_dict=True, include_key=False).items():
        os.makedirs(f"{a.tmp}/p{p:03d}", exist_ok=True)
        part.write_parquet(f"{a.tmp}/p{p:03d}/b{b}.parquet")
    print(f"bucket {b} {time.time()-t0:6.1f}s", flush=True)
parts = sorted(os.listdir(a.tmp))
distinct, sums = 0, dict.fromkeys(NAMES, 0)
for p in parts:
    c = pl.read_parquet(f"{a.tmp}/{p}/*.parquet").group_by("aid_a", "aid_b").agg(pl.col(*NAMES).sum()).sort(["aid_a", "aid_b"])
    distinct += c.height
    for n in NAMES:
        sums[n] += int(c[n].sum())
        c.select("aid_a", "aid_b", pl.col(n).alias("count")).write_parquet(f"{a.tmp}/{n}_{p}.parquet")
    shutil.rmtree(f"{a.tmp}/{p}")
for n in NAMES:
    out = f"{a.out_dir}/base_{n}_{a.pct}pct.parquet"
    pl.concat([pl.scan_parquet(f"{a.tmp}/{n}_{p}.parquet") for p in parts]).sink_parquet(out, compression="zstd")
    R = {"file": os.path.basename(out), "sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "weight": n, "columns": ["aid_a", "aid_b", "count"],
         "sorted_by": ["aid_a", "aid_b"], "sessions": st["sessions"], "events": st["events"], "max_t_avail": st["max_ts"],
         "raw_pairs": raw, "distinct_pairs": distinct, "sum_weight": sums[n], "size_bytes": os.path.getsize(out),
         "peak_rss_gib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)}
    json.dump(R, open(f"{a.stats_dir}/base_{n}_{a.pct}pct.json", "w"), indent=1); print(json.dumps(R, indent=1))
shutil.rmtree(a.tmp, ignore_errors=True)
