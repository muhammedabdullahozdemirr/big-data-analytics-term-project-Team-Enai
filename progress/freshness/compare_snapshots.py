import argparse, json
import polars as pl
from snapshots import SNAP_COLS, list_snapshots, read_snapshot, snapshot_info

ap = argparse.ArgumentParser()
ap.add_argument("--ours", required=True)
ap.add_argument("--theirs", required=True)
ap.add_argument("--out", required=True)
a = ap.parse_args()

ours, theirs = list_snapshots(a.ours), list_snapshots(a.theirs)
R = {"ours": a.ours.rstrip("/").split("/")[-1], "theirs": a.theirs.rstrip("/").split("/")[-1],
     "t_k_only_ours": sorted(set(ours) - set(theirs)), "t_k_only_theirs": sorted(set(theirs) - set(ours)), "snapshots": []}
for t_k in sorted(set(ours) & set(theirs)):
    x = read_snapshot(a.ours, t_k).cast({"count": pl.Int64, "rank": pl.Int8})
    y = read_snapshot(a.theirs, t_k).cast({"count": pl.Int64, "rank": pl.Int8})
    j = x.join(y, on=["aid_a", "rank"], how="full", suffix="_t")
    diff = j.filter(pl.col("aid_b").is_null() | pl.col("aid_b_t").is_null() | (pl.col("aid_b") != pl.col("aid_b_t")) | (pl.col("count") != pl.col("count_t"))).height
    R["snapshots"].append({"t_k": t_k, "rows_ours": x.height, "rows_theirs": y.height, "differing_rows": diff,
                           "identical": x.select(SNAP_COLS).equals(y.select(SNAP_COLS)),
                           "max_t_avail_ours": snapshot_info(a.ours, t_k)["max_t_avail"], "max_t_avail_theirs": snapshot_info(a.theirs, t_k)["max_t_avail"]})
    print(R["snapshots"][-1], flush=True)
assert R["snapshots"], "no common snapshot times"
R["compared"] = len(R["snapshots"]); R["all_identical"] = all(s["identical"] for s in R["snapshots"])
json.dump(R, open(a.out, "w"), indent=1)
print("compared", R["compared"], "all_identical", R["all_identical"], "only ours", len(R["t_k_only_ours"]), "only theirs", len(R["t_k_only_theirs"]))
