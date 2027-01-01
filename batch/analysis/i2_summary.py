import json, glob, gzip, re, statistics as st, sys, os
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
rate = {e["name"]: e["usd_per_h"] for e in json.load(open(rp("cluster_ledger.json")))}
msg = lambda x: x.get("textPayload") or (x.get("jsonPayload") or {}).get("message") or ""
rows = {}; removed = []
for f in sorted(rglob("i2_*_r?.json")):
    d = json.load(open(f)); m = re.match(r"i2_(.+)_x(\d)_pack(on|off)_r(\d)", d["label"]); k, pk = int(m.group(2)), m.group(3); e = d["eventlog"]; cl = d["cluster"]["name"]
    wk = [v for q, v in d["node_usage"].items() if "-w-" in q]
    for line in open(evpath(e["path"])):
        if '"SparkListenerExecutorRemoved"' in line:
            ev = json.loads(line); c = re.search(r"(container_\d+_\d+_\d+_\d+)", ev["Removed Reason"]); x = re.search(r"Exit status: (\d+)", ev["Removed Reason"])
            removed.append({"label": d["label"], "cluster": cl, "executor": ev["Executor ID"], "container": c and c.group(1), "exit": x and int(x.group(1)), "reason": ev["Removed Reason"][:160], "t_after_start_s": round(ev["Timestamp"] / 1000 - d["t_start_epoch"], 1)})
    big = max(e["stages"].values(), key=lambda s: s["shuffle_write_bytes"])
    rows.setdefault((k, pk), []).append({"label": d["label"], "compute_s": round(d["timings"]["total_s"] - d["timings"]["session_s"], 1), "total_s": d["timings"]["total_s"], "matrix_write_s": d["timings"].get("matrix_write_s"),
        "partitions": d["args"]["shuffle_partitions"], "shuffle_gb": e["totals"]["shuffle_write_gb"], "largest_stage_shuffle_gb": round(big["shuffle_write_bytes"] / 1e9, 3), "spill_gb": e["totals"]["disk_spill_gb"], "memory_spill_gb": e["totals"]["memory_spill_gb"],
        "gc_s": e["totals"]["gc_s"], "task_time_s": e["totals"]["task_time_s"], "mem_peak_gib": max(v["mem_used_peak_gib"] for v in wk), "disk_peak_gib": max(v["disk_used_peak_gib"] for v in wk),
        "executors_removed": sum(1 for v in e["executors"].values() if "removed_epoch" in v), "usd": round(rate[cl] * d["submit_wall_s"] / 3600, 3), "fingerprint": d["fingerprint"], "topk_count": d["topk"]["count"],
        "platforms": sorted({v["cpu_platform"] + " (" + v["machine_type"] + ")" for v in d["cpu_platforms"].values()})})
removed = list({(x["label"], x["executor"]): x for x in removed}.values())
for x in removed:
    oo = json.load(gzip.open(lp(f"yarn_logs/{x['cluster']}_google.dataproc.oom-killer.json.gz"))); nm = json.load(gzip.open(lp(f"yarn_logs/{x['cluster']}_hadoop-yarn-nodemanager.json.gz")))
    x["named_in_oom_killer_log"] = bool(x["container"]) and any(x["container"] in msg(o) for o in oo)
    x["yarn_pmem_limit_kill"] = sum(1 for n in nm if x["container"] and x["container"] in msg(n) and "beyond" in msg(n) and "memory" in msg(n))
S = {}
for (k, pk), v in sorted(rows.items()):
    c = [r["compute_s"] for r in v]; g = lambda q: round(st.mean(r[q] for r in v), 3)
    S[f"x{k}_pack{pk}"] = {"n": len(v), "compute_mean_s": round(st.mean(c), 1), "compute_std_s": round(st.stdev(c), 1) if len(c) > 1 else None, "compute_runs_s": c, "matrix_write_mean_s": g("matrix_write_s"), "shuffle_gb": g("shuffle_gb"),
        "largest_stage_shuffle_gb": g("largest_stage_shuffle_gb"), "spill_gb": g("spill_gb"), "gc_s": g("gc_s"), "task_time_s": g("task_time_s"), "mem_peak_gib": max(r["mem_peak_gib"] for r in v), "disk_peak_gib": max(r["disk_peak_gib"] for r in v),
        "executors_removed": [r["executors_removed"] for r in v], "usd_per_run": g("usd"), "runs": v}
eq = {f"x{k}": all(r["fingerprint"] == rows[(k, "off")][0]["fingerprint"] and r["topk_count"] == rows[(k, "off")][0]["topk_count"] for pk in ("off", "on") for r in rows.get((k, pk), [])) for k in sorted({k for k, _ in rows})}
json.dump({"notes": {"pack_key": "on: pair grouped by one int64 (aid << 32) | aid_b, unpacked after aggregation; off: grouped by (aid, aid_b)", "mem_peak_gib": "MemTotal - MemAvailable, page cache not included", "setup": "4 x n2-standard-2 (Intel Ice Lake), 1 executor per worker (5900m x 2 cores), partitions 64 x scale, AQE off, count matrix"},
           "all_runs_same_fingerprint_and_topk": eq, "summary": S, "executors_removed": removed}, open(rp("i2_summary.json"), "w"), indent=1)
print(eq)
for q, v in S.items(): print(q, {a: b for a, b in v.items() if a != "runs"})
for x in removed: print(x)
