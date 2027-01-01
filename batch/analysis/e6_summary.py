import json, glob, gzip, re, statistics as st, sys, os
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
L = json.load(open(rp("cluster_ledger.json"))); rate = {e["name"]: e["usd_per_h"] for e in L}
msg = lambda x: x.get("textPayload") or (x.get("jsonPayload") or {}).get("message") or ""
rows = {}; deaths = []
for f in sorted(rglob("e6_*_x?_r?.json")):
    d = json.load(open(f)); m = re.match(r"e6_(.+)_x(\d)_r(\d)", d["label"]); cfg, k = m.group(1), int(m.group(2)); e = d["eventlog"]; nu = list(d.get("node_usage", {}).values()); cl = d["cluster"]["name"]
    wk = [v for q, v in d.get("node_usage", {}).items() if "-w-" in q] or nu
    for line in open(evpath(e["path"])) if os.path.exists(evpath(e.get("path", ""))) else []:
        if '"SparkListenerExecutorRemoved"' in line:
            ev = json.loads(line); c = re.search(r"(container_\d+_\d+_\d+_\d+).*?Exit status: (\d+)", ev["Removed Reason"], re.S)
            deaths.append({"label": d["label"], "cluster": cl, "container": c and c.group(1), "exit": c and int(c.group(2)), "t_ms": ev["Timestamp"]})
    rows.setdefault((cfg, k), []).append({"label": d["label"], "compute_s": round(d["timings"]["total_s"] - d["timings"]["session_s"], 1), "total_s": d["timings"]["total_s"], "partitions": d["args"]["shuffle_partitions"], "setting": (d.get("memory_setting") or {}).get("name", "E1b" if "w4" in cfg else "default"),
        "exec": f'{d["conf"]["spark.executor.memory"]} x {d["conf"]["spark.executor.cores"]}', "driver": d["conf"].get("spark.driver.memory"), "shuffle_gb": e["totals"]["shuffle_write_gb"], "spill_gb": e["totals"]["disk_spill_gb"],
        "mem_peak_gib": max(v["mem_used_peak_gib"] for v in wk), "mem_total_gib": wk[0]["mem_total_gib"], "disk_peak_gib": max(v["disk_used_peak_gib"] for v in wk), "disk_total_gib": wk[0]["disk_total_gib"],
        "lost": sum(1 for v in e["executors"].values() if "removed_epoch" in v), "usd": round(rate[cl] * d["submit_wall_s"] / 3600, 3), "usd_per_h": rate[cl],
        "platforms": sorted({v["cpu_platform"] + " (" + v["machine_type"] + ")" for v in d.get("cpu_platforms", {}).values()}), "fp_rows": d["fingerprint"]["rows"], "topk_rows": d["topk"]["count"]["rows"]})
deaths = list({(x["label"], x["container"]): x for x in deaths}.values())
for x in deaths:
    oo = json.load(gzip.open(lp(f"yarn_logs/{x['cluster']}_google.dataproc.oom-killer.json.gz"))); nm = json.load(gzip.open(lp(f"yarn_logs/{x['cluster']}_hadoop-yarn-nodemanager.json.gz")))
    hit = [o for o in oo if x["container"] and x["container"] in msg(o)]
    x["oom_killer_names_container"] = len(hit); x["oom_killer_time"] = hit[0]["timestamp"] if hit else None; x["oom_killer_node"] = (hit[0].get("labels") or {}).get("compute.googleapis.com/resource_name") if hit else None
    x["yarn_pmem_limit_kill"] = sum(1 for n in nm if x["container"] and x["container"] in msg(n) and "beyond" in msg(n) and "memory" in msg(n))
S = {}
for (cfg, k), v in sorted(rows.items()):
    c = [r["compute_s"] for r in v]; g = lambda q: round(st.mean(r[q] for r in v), 2)
    S[f"{cfg}_x{k}"] = {"n": len(v), "compute_mean_s": round(st.mean(c), 1), "compute_std_s": round(st.stdev(c), 1) if len(c) > 1 else None, "total_mean_s": g("total_s"), "shuffle_gb": g("shuffle_gb"), "spill_gb": g("spill_gb"),
        "mem_peak_gib": max(r["mem_peak_gib"] for r in v), "disk_peak_gib": max(r["disk_peak_gib"] for r in v), "disk_total_gib": v[0]["disk_total_gib"], "executors_lost": [r["lost"] for r in v], "usd_per_run": g("usd"), "runs": v}
fails = json.load(open(rp("e6_single_failures.json"))) if os.path.exists(rp("e6_single_failures.json")) else []
json.dump({"notes": {"mem_peak_gib": "sampler (batch/dataproc/memsample.sh.tmpl) records MemTotal - MemAvailable from /proc/meminfo, so page cache is not included", "compute_s": "total - session start", "partitions": "64 x scale, AQE off", "prices": "n2-standard-8 hourly price taken as 4 x n2-standard-2 (not verified)"}, "summary": S, "executor_deaths": deaths, "failed_runs": fails}, open(rp("e6_summary.json"), "w"), indent=1)
for q, v in S.items(): print(q, {a: b for a, b in v.items() if a != "runs"}, v["runs"][0]["exec"], v["runs"][0]["driver"], v["runs"][0]["partitions"], v["runs"][0]["platforms"])
for x in deaths: print(x)
for x in fails: print({a: x[a] for a in ("label", "setting", "attempt", "rc", "exit_143_in_output")}, len(x["oom_killer_events"] or []))
