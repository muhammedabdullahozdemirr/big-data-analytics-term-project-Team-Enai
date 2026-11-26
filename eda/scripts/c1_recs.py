import sys, json, time, resource
import polars as pl
sys.path.insert(0, sys.argv[5])  # path to recsys-dataset clone (src.evaluate)
from src.evaluate import prepare_labels, prepare_predictions, get_scores
SPLIT, OUT, PCT, TOPK = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
MAX_EVENTS, WINDOW, HIST, CHUNK = 30, 24 * 3600, 10, 200_000
t0 = time.time(); R = {"matrix_sample_pct": PCT, "topk_neighbours": TOPK, "history_aids_used": HIST}
train = pl.scan_parquet(f"{SPLIT}/train_sessions.parquet")

pop = train.group_by("aid").len().sort(["len", "aid"], descending=[True, False]).head(20).collect(engine="streaming")["aid"].to_list()
R["popularity_top20"] = pop

lf = train.filter((pl.col("session") % 100) < PCT)
last = (lf.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
          .with_columns(pl.int_range(pl.len()).over("session").alias("r")).filter(pl.col("r") < MAX_EVENTS).drop("r"))
agg = (last.join(last, on="session", suffix="_b")
           .filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW))
           .group_by("aid", "aid_b").len().collect(engine="streaming"))
R["matrix_sessions"] = int(lf.select(pl.col("session").n_unique()).collect(engine="streaming").item())
R["matrix_raw_pairs"] = int(agg["len"].sum()); R["matrix_distinct_pairs"] = agg.height
nb = (agg.sort(["aid", "len", "aid_b"], descending=[False, True, False]).with_columns(pl.int_range(pl.len()).over("aid").alias("rk"))
         .filter(pl.col("rk") < TOPK).select("aid", "aid_b", pl.col("len").alias("w")))
del agg
R["neighbour_rows"] = nb.height; R["items_with_neighbours"] = nb["aid"].n_unique(); R["t_matrix_s"] = round(time.time() - t0, 1)
R["matrix_peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
nb.write_parquet(f"{OUT}/c1_neighbours_top{TOPK}_{PCT}pct.parquet")

test = pl.read_parquet(f"{SPLIT}/test_sessions.parquet")
hist = (test.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
            .unique(subset=["session", "aid"], keep="first", maintain_order=True)
            .with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < HIST).select("session", "aid", "rk"))
sessions = hist["session"].unique().sort()
pop_df = pl.DataFrame({"aid": pop, "pscore": list(range(20, 0, -1))}, schema={"aid": pl.Int32, "pscore": pl.Int32})
rows_cov, rows_pop = [], []
for i in range(0, len(sessions), CHUNK):
    ids = sessions[i:i + CHUNK]; h = hist.filter(pl.col("session").is_in(ids.implode()))
    hist_part = h.select("session", pl.col("aid").alias("cand"), (1000 - pl.col("rk")).cast(pl.Float64).alias("score") * 1e6)
    cov_part = (h.join(nb, on="aid", how="inner").select("session", pl.col("aid_b").alias("cand"), pl.col("w").cast(pl.Float64).alias("score"))
                 .group_by("session", "cand").agg(pl.col("score").sum()))
    cov_part = cov_part.join(h.select("session", pl.col("aid").alias("cand")), on=["session", "cand"], how="anti")
    pop_part = pl.DataFrame({"session": ids}, schema={"session": pl.Int32}).join(pop_df, how="cross").select("session", pl.col("aid").alias("cand"), pl.col("pscore").cast(pl.Float64).alias("score") * 1e-3)
    pop_part = pop_part.join(hist_part.select("session", "cand"), on=["session", "cand"], how="anti").join(cov_part.select("session", "cand"), on=["session", "cand"], how="anti")
    allc = pl.concat([hist_part, cov_part, pop_part]).sort(["session", "score", "cand"], descending=[False, True, False])
    top = allc.with_columns(pl.int_range(pl.len()).over("session").alias("rk")).filter(pl.col("rk") < 20).group_by("session", maintain_order=True).agg(pl.col("cand").cast(pl.Utf8).str.join(" ").alias("labels"))
    rows_cov.append(top)
    rows_pop.append(pl.DataFrame({"session": ids}, schema={"session": pl.Int32}).with_columns(pl.lit(" ".join(map(str, pop))).alias("labels")))
    print(f"  chunk {i//CHUNK+1}: {len(ids):,} sessions  {time.time()-t0:7.1f}s", flush=True)
def write_sub(parts, path):
    df = pl.concat(parts)
    sub = pl.concat([df.select((pl.col("session").cast(pl.Utf8) + f"_{t}").alias("session_type"), "labels") for t in ("clicks", "carts", "orders")])
    sub.write_csv(path); return sub.height
R["submission_rows_covis"] = write_sub(rows_cov, f"{OUT}/c1_pred_covis_{PCT}pct.csv")
R["submission_rows_pop"] = write_sub(rows_pop, f"{OUT}/c1_pred_popularity.csv")
R["t_recs_s"] = round(time.time() - t0, 1)

labels = prepare_labels(open(f"{SPLIT}/test_labels.jsonl").readlines())
for name, path in (("covis", f"{OUT}/c1_pred_covis_{PCT}pct.csv"), ("popularity", f"{OUT}/c1_pred_popularity.csv")):
    preds = prepare_predictions(open(path).readlines()[1:])
    R[f"recall20_{name}"] = {k: round(v, 5) for k, v in get_scores(labels, preds).items()}
R["t_total_s"] = round(time.time() - t0, 1); R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(f"{OUT}/c_quality_{PCT}pct.json", "w"), indent=1); print(json.dumps(R, indent=1))
