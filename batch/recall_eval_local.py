import json, sys, time, os
import polars as pl
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "recsys", "freshness"))
from recs import recommend, evaluate

src, topk_dir, clone, out = sys.argv[1:5]
D = os.path.expanduser("~/data/otto/local_split")
R = json.load(open(src)); t0, t1 = R["train"]["ts_range"]; pop = R["popularity_top20"]
test = pl.read_parquet(f"{D}/test_sessions.parquet")
E = {"source_run": os.path.basename(src), "evaluated": "local (cluster pip install failed: no internet on the cluster; top-k parquet from the cluster run)", "polars": pl.__version__,
     "test": {"events": test.height, "sessions": test["session"].n_unique()}, "topk_check": {}, "recall20": {}, "timings": {}}
for name in ("count", "general", "cartorder", "buy2buy"):
    raw = pl.read_parquet(f"{topk_dir}/topk_{name}/*.parquet")
    chk = {"rows": raw.height, "items": raw["aid"].n_unique(), "sum_aid_b": int(raw["aid_b"].cast(pl.Int64).sum())}
    chk["matches_cluster"] = all(chk[k] == R["topk"][name][k] for k in ("rows", "items", "sum_aid_b"))
    E["topk_check"][name] = chk
    nb = raw.select(pl.col("aid").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("w").cast(pl.Float64))
    if name == "general": nb = nb.with_columns(pl.col("w") / float(t1 - t0))
    t = time.time(); pred = recommend(test, nb, pop); E["timings"][f"recs_{name}_s"] = round(time.time() - t, 2)
    t = time.time(); e = evaluate(pred, f"{D}/test_labels.jsonl", clone); E["timings"][f"eval_{name}_s"] = round(time.time() - t, 2)
    e["neighbour_rows"] = nb.height; e["items_with_neighbours"] = nb["aid"].n_unique(); e["pred_sessions"] = pred.height; e["max_w"] = float(nb["w"].max())
    E["recall20"][name] = e; print(name, chk, e["recall20"], flush=True); del nb, pred, raw
pred = recommend(test, pl.DataFrame(schema={"aid": pl.Int32, "aid_b": pl.Int32, "w": pl.Float64}), pop)
E["recall20"]["popularity_fill_only"] = evaluate(pred, f"{D}/test_labels.jsonl", clone); print("popfill", E["recall20"]["popularity_fill_only"]["recall20"])
json.dump(E, open(out, "w"), indent=1)
