import argparse, json, os, resource, shutil, time
import polars as pl
from sliding import pair_counts

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--stats", required=True)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--tmp", default=os.path.expanduser("~/data/otto/freshness_tmp/base"))
ap.add_argument("--step", type=int, default=250_000, help="aid_a range per merge partition; lower it for larger samples")
a = ap.parse_args()
t0 = time.time()
train = pl.scan_parquet(f"{a.split}/train_sessions.parquet").filter((pl.col("session") % 100) < a.pct)
st = train.select(pl.len().alias("events"), pl.col("session").n_unique().alias("sessions"), pl.col("ts").max().alias("max_ts")).collect(engine="streaming").row(0, named=True)
shutil.rmtree(a.tmp, ignore_errors=True)
raw = 0
for b in range(a.pct):
    c = pair_counts(train.filter((pl.col("session") % 100) == b).collect())
    raw += int(c["n"].sum())
    for (p,), part in c.with_columns((pl.col("aid_a") // a.step).alias("p")).partition_by("p", as_dict=True, include_key=False).items():
        os.makedirs(f"{a.tmp}/p{p:03d}", exist_ok=True)
        part.write_parquet(f"{a.tmp}/p{p:03d}/b{b}.parquet")
    print(f"bucket {b} {time.time()-t0:6.1f}s", flush=True)
parts = sorted(os.listdir(a.tmp))
distinct = 0
for p in parts:
    c = (pl.read_parquet(f"{a.tmp}/{p}/*.parquet").group_by("aid_a", "aid_b").agg(pl.col("n").sum().cast(pl.Int32).alias("count"))
           .sort(["aid_a", "aid_b"]))
    distinct += c.height
    c.write_parquet(f"{a.tmp}/{p}.parquet")
    shutil.rmtree(f"{a.tmp}/{p}")
pl.concat([pl.scan_parquet(f"{a.tmp}/{p}.parquet") for p in parts]).sink_parquet(a.out, compression="zstd")
shutil.rmtree(a.tmp, ignore_errors=True)
R = {"file": os.path.basename(a.out), "sample": f"session % 100 < {a.pct}", "pair_rule": "sliding", "columns": ["aid_a", "aid_b", "count"],
     "sorted_by": ["aid_a", "aid_b"], "sessions": st["sessions"], "events": st["events"], "max_t_avail": st["max_ts"],
     "raw_pairs": raw, "distinct_pairs": distinct, "size_bytes": os.path.getsize(a.out),
     "peak_rss_gib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)}
json.dump(R, open(a.stats, "w"), indent=1); print(json.dumps(R, indent=1))
