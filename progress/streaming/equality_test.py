import os, json, argparse
import polars as pl
from slices import load_slice, PQ
from ref_sliding import ref_frame

ap = argparse.ArgumentParser()
ap.add_argument("--runs", nargs="+", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--pq", default=PQ)
ap.add_argument("--start-h", type=float, default=0.0)
ap.add_argument("--hours", type=float, default=1.0)
ap.add_argument("--mod", type=int, default=100)
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

df, sl = load_slice(a.pq, a.start_h, a.hours, a.mod)
ref = ref_frame(df)
R = {"slice": sl, "rule": "sliding: i = max(0, j-30) .. j-1, ts_j - ts_i <= 86400, aid_i != aid_j, both ordered pairs",
     "reference": {"impl": "ref_sliding.py (pure Python)", "pairs_total": int(ref["n_ref"].sum()), "distinct_keys": ref.height}, "runs": {}}
ok = True
for run in a.runs:
    d = (pl.scan_parquet(os.path.join(a.root, run, "deltas", "**", "*.parquet")).group_by("aid_a", "aid_b")
         .agg(pl.col("n").sum(), pl.col("n_cross").sum()).collect())
    j = ref.join(d, on=["aid_a", "aid_b"], how="full", coalesce=True)
    only_ref = j.filter(pl.col("n").is_null()).height
    only_stream = j.filter(pl.col("n_ref").is_null()).height
    diff = j.filter(pl.col("n").is_not_null() & pl.col("n_ref").is_not_null() & (pl.col("n") != pl.col("n_ref"))).height
    match = j.filter(pl.col("n") == pl.col("n_ref")).height
    eq = only_ref == 0 and only_stream == 0 and diff == 0 and int(d["n"].sum()) == int(ref["n_ref"].sum())
    ok &= eq
    R["runs"][run] = {"pairs_total": int(d["n"].sum()), "pairs_cross_batch": int(d["n_cross"].sum()),
                      "pairs_within_batch_only": int(d["n"].sum() - d["n_cross"].sum()), "distinct_keys": d.height, "keys_matching": match,
                      "keys_count_differs": diff, "keys_only_in_reference": only_ref, "keys_only_in_streaming": only_stream, "equal": eq}
R["all_equal"] = ok
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
