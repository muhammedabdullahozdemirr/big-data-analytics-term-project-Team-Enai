import json, os, sys, time, resource
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp
import polars as pl

MAX_PREV, WINDOW = 30, 86400


def batch_counts(df):
    last = (df.lazy().sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
              .with_columns(pl.int_range(pl.len()).over("session").alias("r")).filter(pl.col("r") < MAX_PREV).drop("r"))
    return (last.join(last, on="session", suffix="_b")
                .filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
                .group_by(pl.col("aid").alias("aid_a"), "aid_b").len(name="n").collect(engine="streaming"))


PQ = os.path.expanduser("~/data/otto/train.parquet"); P = 64
pct = int(sys.argv[1]) if len(sys.argv) > 1 else 20; out = sys.argv[2] if len(sys.argv) > 2 else rp("combiner_ratio.json")
t0 = time.time(); ev = pl.scan_parquet(PQ)
if pct < 100: ev = ev.filter(pl.col("session") % 100 < pct)
ev = ev.with_columns((pl.col("session").hash(seed=0) % P).alias("p")).collect()
parts = []; keys = []
for p in range(P):
    c = batch_counts(ev.filter(pl.col("p") == p).drop("p"))
    parts.append({"partition": p, "raw_pairs": int(c["n"].sum()), "distinct_pairs_in_partition": c.height})
    if pct < 100: keys.append(c.select((pl.col("aid_a").cast(pl.Int64) * 4294967296 + pl.col("aid_b").cast(pl.Int64)).alias("k"), "n"))
    del c
if pct < 100:
    allk = pl.concat(keys).group_by("k").agg(pl.col("n").sum()); gd, gr, gsrc = allk.height, int(allk["n"].sum()), "computed here from the per-partition counts"
else:
    fp = json.load(open(rp("e1_w2_e2std2_p100_r1.json")))["fingerprint"]; gd, gr, gsrc = fp["rows"], fp["sum_count"], "results/batch/e1/e1_w2_e2std2_p100_r1.json fingerprint (not recomputed here: the full key set does not fit in laptop memory at once)"
raw = sum(x["raw_pairs"] for x in parts); sent = sum(x["distinct_pairs_in_partition"] for x in parts); r = [x["distinct_pairs_in_partition"] / x["raw_pairs"] for x in parts]
R = {"what": "count only, no timing: rows that leave a partition after local pre-aggregation (distinct (aid_a, aid_b) inside the partition) divided by raw pairs",
     "data": "train.parquet" + ("" if pct == 100 else f", sessions with session % 100 < {pct}"), "pct": pct, "partitions": P,
     "partition_rule": "polars hash(session, seed 0) % 64; Spark uses its own Murmur3 hash, so the split is the same kind (sessions spread by hash over 64 parts) but not the same assignment",
     "pair_rule": "batch_counts copied unchanged from freshness/check_batch.py (that file cannot be imported, it runs on import): last 30 events of a session by (ts, idx), ordered pairs with aid_a != aid_b and |ts difference| <= 86400 s",
     "events": ev.height, "sessions": ev["session"].n_unique(), "raw_pairs": raw, "rows_after_local_preaggregation": sent, "ratio_rows_sent_per_raw_pair": round(sent / raw, 4),
     "global_distinct_pairs": gd, "global_raw_pairs_check": gr, "raw_pairs_match_check": gr == raw, "global_source": gsrc, "ratio_global_distinct_per_raw_pair": round(gd / raw, 4),
     "rows_sent_per_global_distinct_pair": round(sent / gd, 4), "per_partition_ratio_min_median_max": [round(min(r), 4), round(sorted(r)[len(r) // 2], 4), round(max(r), 4)],
     "wall_s_not_a_benchmark": round(time.time() - t0, 1), "process_peak_rss_gib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2), "per_partition": parts}
if os.path.exists(out): D = json.load(open(out))
else: D = {}
D[f"pct{pct}"] = R; json.dump(D, open(out, "w"), indent=1)
print(json.dumps({k: v for k, v in R.items() if k != "per_partition"}, indent=1))
