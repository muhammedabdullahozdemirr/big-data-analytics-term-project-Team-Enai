import argparse, json, os, resource, shutil, time
import polars as pl
from recs import evaluate, popularity, recommend, top_neighbours
from sliding import pair_counts

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--clone", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--topk", type=int, default=20)
ap.add_argument("--tmp", default=os.path.expanduser("~/data/otto/freshness_tmp"))
ap.add_argument("--neighbours", help="existing aid, aid_b, w parquet; skips the sliding build")
ap.add_argument("--save-neighbours")
ap.add_argument("--compare-csv", help="c1_recs.py prediction csv to compare against")
a = ap.parse_args()
PARTS = 8
t0 = time.time()
train = pl.scan_parquet(f"{a.split}/train_sessions.parquet")
R = {"variant": "static", "matrix_sample": f"session % 100 < {a.pct}", "topk_neighbours": a.topk, "eval_sessions": "all"}

if a.neighbours:
    R["pair_rule"] = f"precomputed: {os.path.basename(a.neighbours)}"
    nb = pl.read_parquet(a.neighbours)
else:
    R["pair_rule"] = "sliding"
    shutil.rmtree(a.tmp, ignore_errors=True)
    raw = 0
    for b in range(a.pct):
        c = pair_counts(train.filter((pl.col("session") % 100) == b).collect())
        raw += int(c["n"].sum())
        for (p,), part in c.with_columns((pl.col("aid_a") % PARTS).alias("p")).partition_by("p", as_dict=True, include_key=False).items():
            os.makedirs(f"{a.tmp}/p{p}", exist_ok=True)
            part.write_parquet(f"{a.tmp}/p{p}/b{b}.parquet")
        print(f"bucket {b} {time.time()-t0:6.1f}s", flush=True)
    nbs, distinct = [], 0
    for p in range(PARTS):
        c = pl.read_parquet(f"{a.tmp}/p{p}/*.parquet").group_by("aid_a", "aid_b").agg(pl.col("n").sum())
        distinct += c.height
        nbs.append(top_neighbours(c, a.topk))
    nb = pl.concat(nbs)
    shutil.rmtree(a.tmp, ignore_errors=True)
    R["matrix_raw_pairs"] = raw; R["matrix_distinct_pairs"] = distinct
    R["t_matrix_s"] = round(time.time() - t0, 1)
    if a.save_neighbours:
        nb.write_parquet(a.save_neighbours)
R["neighbour_rows"] = nb.height; R["items_with_neighbours"] = nb["aid"].n_unique()

t = time.time()
pop = popularity(train)
pred = recommend(pl.read_parquet(f"{a.split}/test_sessions.parquet"), nb, pop)
R["popularity_source"] = "train_sessions.parquet (local-train)"; R["pred_sessions"] = pred.height
R["t_recs_s"] = round(time.time() - t, 1)
if a.compare_csv:
    ref = (pl.scan_csv(a.compare_csv).filter(pl.col("session_type").str.ends_with("_clicks"))
             .select(pl.col("session_type").str.replace("_clicks", "").cast(pl.Int32).alias("session"), pl.col("labels").alias("ref")).collect())
    j = pred.join(ref, on="session", how="full")
    R["pred_rows_differing_from_c1_csv"] = j.filter(pl.col("labels").is_null() | pl.col("ref").is_null() | (pl.col("labels") != pl.col("ref"))).height
    del ref, j
t = time.time()
R.update(evaluate(pred, f"{a.split}/test_labels.jsonl", a.clone))
R["t_eval_s"] = round(time.time() - t, 1); R["t_total_s"] = round(time.time() - t0, 1)
R["peak_rss_gib"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30, 2)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
