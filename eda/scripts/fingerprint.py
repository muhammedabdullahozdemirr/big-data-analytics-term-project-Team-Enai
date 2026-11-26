import sys, json, polars as pl
# order-independent fingerprint of a (aid, aid_b, count) table
out = {}
for name, path, col in [(sys.argv[i], sys.argv[i + 1], sys.argv[i + 2]) for i in range(1, len(sys.argv) - 1, 3)]:
    lf = pl.scan_parquet(path).select("aid", "aid_b", pl.col(col).cast(pl.Int64).alias("c"))
    r = lf.select(pl.len().alias("rows"), pl.col("c").sum().alias("sum_count"),
                  pl.struct(["aid", "aid_b", "c"]).hash(seed=7).cast(pl.UInt64).sum().alias("hash_sum"),
                  (pl.col("aid").cast(pl.Int64) * pl.col("c")).sum().alias("s1"), (pl.col("aid_b").cast(pl.Int64) * pl.col("c")).sum().alias("s2")).collect(engine="streaming").row(0, named=True)
    out[name] = {k: int(v) for k, v in r.items()}
names = list(out); out["identical"] = all(out[n] == out[names[0]] for n in names[1:])
print(json.dumps(out)); json.dump(out, open(sys.argv[-1], "w"), indent=1) if sys.argv[-1].endswith(".json") else None
