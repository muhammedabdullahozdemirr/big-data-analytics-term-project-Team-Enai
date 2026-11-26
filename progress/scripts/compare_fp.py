import sys, json
job, ref = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))
old = json.load(open(sys.argv[3])) if len(sys.argv) > 3 else None
out = {"job": sys.argv[1], "ref": sys.argv[2], "checks": {}}
jf, rf = job["fingerprint"], ref["fingerprint"]
out["checks"]["matrix"] = {k: {"job": jf[k], "ref": rf[k], "equal": jf[k] == rf[k]} for k in jf}
for name, d in job["topk"].items():
    out["checks"][f"topk_{name}"] = {k: {"job": d[k], "ref": ref["topk"][name][k], "equal": d[k] == ref["topk"][name][k]} for k in d}
if old:
    o = old.get("ref") or old.get("polars")
    out["checks"]["old_polars_fingerprint"] = {k: {"job": jf[k], "old": o[k], "equal": jf[k] == o[k]} for k in ("rows", "sum_count", "s1", "s2")}
out["identical"] = all(v["equal"] for c in out["checks"].values() for v in c.values())
print(json.dumps({"identical": out["identical"], "failed": [f"{c}.{k}" for c, d in out["checks"].items() for k, v in d.items() if not v["equal"]],
                  "n_checks": sum(len(d) for d in out["checks"].values())}))
if len(sys.argv) > 4: json.dump(out, open(sys.argv[4], "w"), indent=1)
