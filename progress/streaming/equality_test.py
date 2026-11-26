import os, sys, json, argparse
import polars as pl
from slices import load_slice, PQ
from ref_sliding import ref_frame

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "freshness"))
from sliding import pair_counts

ap = argparse.ArgumentParser()
ap.add_argument("--runs", nargs="*", default=[])
ap.add_argument("--out", required=True)
ap.add_argument("--pq", default=PQ)
ap.add_argument("--start-h", type=float, default=0.0)
ap.add_argument("--hours", type=float, default=1.0)
ap.add_argument("--mod", type=int, default=100)
ap.add_argument("--ref", choices=["python", "polars", "both"], default="polars")
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

df, sl = load_slice(a.pq, a.start_h, a.hours, a.mod)
KEY = ["aid_a", "aid_b"]
IMPL = {"python": "progress/streaming/ref_sliding.py (pure Python)", "polars": "progress/freshness/sliding.py pair_counts (Polars)"}
refs = {}
if a.ref in ("python", "both"): refs["python"] = ref_frame(df)
if a.ref in ("polars", "both"): refs["polars"] = pair_counts(df).select(pl.col("aid_a").cast(pl.Int32), pl.col("aid_b").cast(pl.Int32), pl.col("n").cast(pl.Int64).alias("n_ref"))
main = "polars" if "polars" in refs else "python"
ref = refs[main]
R = {"slice": sl, "rule": "sliding: i = max(0, j-30) .. j-1, ts_j - ts_i <= 86400, aid_i != aid_j, both ordered pairs",
     "reference": {"impl": IMPL[main], "pairs_total": int(ref["n_ref"].sum()), "distinct_keys": ref.height}, "runs": {}}
if a.ref == "both":
    j = refs["python"].join(refs["polars"].rename({"n_ref": "n_pl"}), on=KEY, how="full", coalesce=True)
    bad = j.filter(pl.col("n_ref").is_null() | pl.col("n_pl").is_null() | (pl.col("n_ref") != pl.col("n_pl"))).height
    R["reference_check"] = {"python": {"impl": IMPL["python"], "pairs_total": int(refs["python"]["n_ref"].sum()), "distinct_keys": refs["python"].height},
                            "polars": {"impl": IMPL["polars"], "pairs_total": int(refs["polars"]["n_ref"].sum()), "distinct_keys": refs["polars"].height},
                            "keys_differing": bad, "equal": bad == 0}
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
R["all_equal"] = ok and R.get("reference_check", {}).get("equal", True)
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
