import sys, json, glob, os, csv
J, D, PREFIX = sys.argv[1], sys.argv[2], sys.argv[3]
r = json.load(open(J)); t0, t1 = r["t_start_epoch"], r["t_end_epoch"]; out = {}
for f in sorted(glob.glob(os.path.join(D, PREFIX + "*.csv"))):
    rows = [x for x in csv.DictReader(open(f)) if x["epoch"].isdigit() and t0 <= int(x["epoch"]) <= t1]
    if not rows: continue
    gib = lambda kb: round(int(kb) / 2**20, 2)
    out[os.path.basename(f)[:-4]] = {"samples": len(rows), "mem_total_gib": gib(rows[0]["mem_total_kb"]), "mem_used_peak_gib": gib(max(int(x["mem_used_kb"]) for x in rows)),
        "mem_used_start_gib": gib(rows[0]["mem_used_kb"]), "disk_total_gib": gib(rows[0]["disk_total_kb"]),
        "disk_used_start_gib": gib(rows[0]["disk_used_kb"]), "disk_used_peak_gib": gib(max(int(x["disk_used_kb"]) for x in rows))}
r["node_usage"] = out; json.dump(r, open(J, "w"), indent=1); print(json.dumps(out, indent=1))
