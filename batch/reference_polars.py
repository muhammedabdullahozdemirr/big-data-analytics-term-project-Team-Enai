import sys, json, time
import polars as pl
PQ, PCT, OUT = sys.argv[1], int(sys.argv[2]), sys.argv[3]
MAX_EVENTS, WINDOW_S, K, P1, P2 = 30, 24 * 3600, 20, 1000003, 1000000007
t0 = time.time()
lf = pl.scan_parquet(PQ)
tmin, tmax = lf.select(pl.col("ts").min().alias("a"), pl.col("ts").max().alias("b")).collect().row(0)
ev = lf.filter((pl.col("session") % 100) < PCT) if PCT < 100 else lf
last = (ev.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
          .with_columns(pl.int_range(pl.len()).over("session").alias("r")).filter(pl.col("r") < MAX_EVENTS).select("session", "aid", "ts", "type"))
pairs = last.join(last, on="session", suffix="_b").filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW_S))
tw = pl.when(pl.col("type_b") == 1).then(6).when(pl.col("type_b") == 2).then(3).otherwise(1).cast(pl.Int64)
agg = (pairs.group_by("aid", "aid_b").agg(pl.len().cast(pl.Int64).alias("c"), pl.col("ts").cast(pl.Int64).sum().alias("s_ts"), tw.sum().alias("w_type"),
        ((pl.col("type") > 0) & (pl.col("type_b") > 0)).cast(pl.Int64).sum().alias("c_buy")).collect(engine="streaming"))
A, B, C = pl.col("aid").cast(pl.Int64), pl.col("aid_b").cast(pl.Int64), pl.col("c")
fp = agg.select(pl.len().alias("rows"), C.sum().alias("sum_count"), (A * C).sum().alias("s1"), (B * C).sum().alias("s2"),
                ((((A * P1 + B) * (C % P1)) + C) % P2).sum().alias("h"), pl.col("s_ts").sum().alias("sum_s_ts"), pl.col("w_type").sum().alias("sum_w_type"),
                pl.col("c_buy").sum().alias("sum_c_buy"), (pl.col("c_buy") > 0).cast(pl.Int64).sum().alias("rows_buy")).row(0, named=True)
W = {"count": C, "general": C * (tmax - tmin) + 3 * (pl.col("s_ts") - C * tmin), "cartorder": pl.col("w_type"), "buy2buy": pl.col("c_buy")}
topk = {}
for name, w in W.items():
    src = agg.filter(pl.col("c_buy") > 0) if name == "buy2buy" else agg
    t = (src.select("aid", "aid_b", w.alias("w")).sort(["aid", "w", "aid_b"], descending=[False, True, False])
            .with_columns((pl.int_range(pl.len()).over("aid") + 1).alias("rn")).filter(pl.col("rn") <= K))
    topk[name] = t.select(pl.len().alias("rows"), pl.col("aid").n_unique().alias("items"), pl.col("aid_b").cast(pl.Int64).sum().alias("sum_aid_b"),
                          (((A * P1 + B) * pl.col("rn")) % P2).sum().alias("h")).row(0, named=True)
R = {"engine": "polars", "pct": PCT, "ts_range": [int(tmin), int(tmax)], "fingerprint": {k: int(v) for k, v in fp.items()},
     "topk": {n: {k: int(v) for k, v in d.items()} for n, d in topk.items()}, "t_total_s": round(time.time() - t0, 1)}
json.dump(R, open(OUT, "w"), indent=1); print(json.dumps(R))
