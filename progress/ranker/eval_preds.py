"""Official evaluator on the re-ranked lists: one prediction table per target (session, labels), downloaded from the bucket."""
import argparse, glob, json, os, shutil, subprocess, sys
import polars as pl
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "freshness"))
from recs import TYPES, WEIGHTS, evaluate

ap = argparse.ArgumentParser()
ap.add_argument("--pred", required=True, help="gs://.../<variant> with clicks/, carts/, orders/")
ap.add_argument("--labels", required=True)
ap.add_argument("--clone", default=os.path.expanduser("~/data/otto/recsys-dataset"))
ap.add_argument("--tmp", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--key", required=True)
ap.add_argument("--baselines", nargs="*", default=[], help="name=recall")
a = ap.parse_args()
hits, labels = {}, {}
for t in TYPES:
    d = f"{a.tmp}/{t}"
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    objs = [o for o in subprocess.run(["gcloud", "storage", "ls", f"{a.pred}/{t}/"], capture_output=True, text=True, timeout=120).stdout.split() if o.endswith(".parquet")]
    assert objs
    for i, o in enumerate(objs):  # gcloud storage cp of several objects hung on this machine; cat downloads one stream at a time
        with open(f"{d}/p{i}.parquet", "wb") as f:
            assert subprocess.run(["gcloud", "storage", "cat", o], stdout=f, timeout=600).returncode == 0
    p = pl.read_parquet(f"{d}/*.parquet").with_columns(pl.col("session").cast(pl.Int32))
    n = p.select(pl.col("labels").str.split(" ").alias("l")).select(pl.col("l").list.len().alias("n"), pl.col("l").list.n_unique().alias("u"))
    assert p["session"].n_unique() == p.height and n["n"].max() <= 20 and (n["n"] == n["u"]).all()
    e = evaluate(p, a.labels, a.clone)
    hits[t], labels[t] = e["hits"][t], e["labels"][t]
    shutil.rmtree(d)
r = {t: hits[t] / labels[t] for t in TYPES}
r["total"] = sum(r[t] * WEIGHTS[t] for t in TYPES)
R = json.load(open(a.out)) if os.path.exists(a.out) else {}
R[a.key] = {"pred": a.pred, "evaluator": "recsys-dataset/src/evaluate.py functions (freshness/recs.evaluate)", "recall20": {k: round(v, 5) for k, v in r.items()}, "hits": hits, "labels": labels,
            "difference_to": {b.split("=")[0]: round(r["total"] - float(b.split("=")[1]), 5) for b in a.baselines}}
json.dump(R, open(a.out, "w"), indent=1)
print(json.dumps(R[a.key], indent=1))
