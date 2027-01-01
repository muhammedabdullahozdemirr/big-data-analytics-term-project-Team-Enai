import json, resource, sys, time
import polars as pl
from sliding import MAX_PREV, WINDOW, pair_counts

SPLIT, PCT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
KEY = ["aid_a", "aid_b"]
SUBSETS = ("le30_within_24h", "le30_any_span", "all_sessions")
FIELDS = ("events", "sessions", "batch_raw_pairs", "sliding_raw_pairs", "mismatched_keys", "t_batch_s", "t_sliding_s")


def batch_counts(df):
    last = (df.lazy().sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
              .with_columns(pl.int_range(pl.len()).over("session").alias("r")).filter(pl.col("r") < MAX_PREV).drop("r"))
    return (last.join(last, on="session", suffix="_b")
                .filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
                .group_by(pl.col("aid").alias("aid_a"), "aid_b").len(name="n").collect(engine="streaming"))


def compare(df):
    t = time.time(); b = batch_counts(df); tb = time.time() - t
    t = time.time(); s = pair_counts(df); ts = time.time() - t
    j = b.join(s, on=KEY, how="full", suffix="_s")
    bad = j.filter(pl.col("n").is_null() | pl.col("n_s").is_null() | (pl.col("n") != pl.col("n_s"))).height
    return {"events": df.height, "sessions": df["session"].n_unique(),
            "batch_raw_pairs": int(b["n"].sum()), "sliding_raw_pairs": int(s["n"].sum()),
            "mismatched_keys": bad, "t_batch_s": tb, "t_sliding_s": ts}


R = {"sample": f"session % 100 < {PCT}", "compared_per_bucket": "session % 100 == b", "files": {}}
for name in ("train_sessions", "test_sessions_full"):
    tot = {k: dict.fromkeys(FIELDS, 0) for k in SUBSETS}
    n_sessions = n_gt30 = 0
    for b in range(PCT):
        ev = pl.scan_parquet(f"{SPLIT}/{name}.parquet").filter((pl.col("session") % 100) == b).collect()
        st = ev.group_by("session").agg(pl.len().alias("n"), (pl.col("ts").max() - pl.col("ts").min()).alias("span"))
        short = st.filter(pl.col("n") <= MAX_PREV)
        within = short.filter(pl.col("span") <= WINDOW)
        n_sessions += st.height; n_gt30 += st.height - short.height
        parts = {"le30_within_24h": ev.join(within.select("session"), on="session", how="semi"),
                 "le30_any_span": ev.join(short.select("session"), on="session", how="semi"), "all_sessions": ev}
        for k, df in parts.items():
            for f, v in compare(df).items():
                tot[k][f] += v
        print(name, "bucket", b, flush=True)
    for k in SUBSETS:
        tot[k]["identical"] = tot[k]["mismatched_keys"] == 0
        tot[k]["t_batch_s"] = round(tot[k]["t_batch_s"], 1); tot[k]["t_sliding_s"] = round(tot[k]["t_sliding_s"], 1)
    R["files"][name] = {"sessions": n_sessions, "sessions_gt30": n_gt30, **tot}
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R, indent=1))
