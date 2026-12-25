"""Kaggle file from the re-ranked lists of the official test sessions (one prediction table per target in the bucket). Nothing is submitted."""
import argparse, json, os, shutil, subprocess
import polars as pl

TYPES = ("clicks", "carts", "orders")
ap = argparse.ArgumentParser()
ap.add_argument("--pred", required=True)
ap.add_argument("--test", default=os.path.expanduser("~/data/otto/test.parquet"))
ap.add_argument("--tmp", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--stats", required=True)
a = ap.parse_args()
n_sessions = pl.scan_parquet(a.test).select(pl.col("session").n_unique()).collect().item()
rows = []
for i, t in enumerate(TYPES):
    d = f"{a.tmp}/{t}"
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    objs = [o for o in subprocess.run(["gcloud", "storage", "ls", f"{a.pred}/{t}/"], capture_output=True, text=True, timeout=120).stdout.split() if o.endswith(".parquet")]
    assert objs
    for j, o in enumerate(objs):
        with open(f"{d}/p{j}.parquet", "wb") as f:
            assert subprocess.run(["gcloud", "storage", "cat", o], stdout=f, timeout=600).returncode == 0
    p = pl.read_parquet(f"{d}/*.parquet")
    n = p.select(pl.col("labels").str.split(" ").alias("l")).select(pl.col("l").list.len().alias("n"), pl.col("l").list.n_unique().alias("u"))
    assert p.height == n_sessions == p["session"].n_unique() and n["n"].min() == n["n"].max() == 20 and n["u"].min() == 20
    rows.append(p.select("session", pl.lit(i).alias("o"), (pl.col("session").cast(pl.Utf8) + "_" + t).alias("session_type"), "labels"))
    shutil.rmtree(d)
sub = pl.concat(rows).sort(["session", "o"]).select("session_type", "labels")
sub.write_csv(a.out)
with open(a.out) as f:
    head = [next(f).rstrip("\n") for _ in range(4)]
assert sub.height == 3 * n_sessions and head[0] == "session_type,labels"
S = {"file": a.out, "rows": sub.height, "expected_rows": 3 * n_sessions, "test_sessions": n_sessions, "header": head[0], "first_rows": [h[:60] for h in head[1:]], "labels_per_row": 20,
     "duplicate_labels_in_a_row": 0, "size_bytes": os.path.getsize(a.out), "pred": a.pred, "submitted": False}
json.dump(S, open(a.stats, "w"), indent=1); print(json.dumps(S, indent=1))
