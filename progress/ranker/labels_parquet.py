"""test_labels.jsonl -> parquet (session, type, aid), one row per label."""
import json, sys
import polars as pl
rows = []
with open(sys.argv[1]) as f:
    for line in f:
        d = json.loads(line); s, l = d["session"], d["labels"]
        if l.get("clicks") is not None:
            rows.append((s, "clicks", l["clicks"]))
        for t in ("carts", "orders"):
            rows.extend((s, t, x) for x in set(l.get(t, [])))
out = pl.DataFrame(rows, schema={"session": pl.Int32, "type": pl.Utf8, "aid": pl.Int32}, orient="row")
out.write_parquet(sys.argv[2])
print(out.group_by("type").len().sort("type").to_dicts())
