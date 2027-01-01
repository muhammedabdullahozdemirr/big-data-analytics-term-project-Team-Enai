import csv, glob, json, statistics as st, sys
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath

GIB = 1024 ** 3
STAGES = {"1": "read_sessions", "2": "pair_gen", "3": "pair_agg_write", "7": "topk_map", "8": "topk_write"}
r3 = lambda x: None if x is None else round(x, 3)


def mem_series(cluster):
    out = {}
    for f in glob.glob(lp(f"mem/{cluster}-w-*.csv")):
        rows = [(int(r["epoch"]), int(r["mem_used_kb"]) / 1024 ** 2, int(r["mem_total_kb"]) / 1024 ** 2) for r in csv.DictReader(open(f))]
        out[f.split("/")[-1][:-4]] = rows
    return out


def window(series, t0, t1):
    per = {n: [u for t, u, _ in rows if t0 <= t <= t1] for n, rows in series.items()}
    per = {n: v for n, v in per.items() if v}
    if not per: return None
    return {"worker_used_max_gib": r3(max(max(v) for v in per.values())), "worker_used_mean_gib": r3(st.mean(st.mean(v) for v in per.values())),
            "per_worker_max_gib": {n: r3(max(v)) for n, v in sorted(per.items())}}


def one(path):
    d = json.load(open(path)); ev = d["eventlog"]; series = mem_series(d["cluster"]["name"])
    host = lambda h: h.split(".")[0]
    app0 = None; sub = {}; done = {}; ntask = {}; resub = []; fails = []; removed = []; added = {}; smet = {}; ran = {}
    for line in open(evpath(ev["path"])):
        e = json.loads(line); k = e["Event"]
        if k == "SparkListenerApplicationStart": app0 = e["Timestamp"] / 1000
        elif k == "SparkListenerStageSubmitted":
            s = e["Stage Info"]
            if s["Stage Attempt ID"] > 0: resub.append({"stage": s["Stage ID"], "attempt": s["Stage Attempt ID"], "tasks": s["Number of Tasks"]})
            else: ntask[str(s["Stage ID"])] = s["Number of Tasks"]
        elif k == "SparkListenerStageCompleted":
            s = e["Stage Info"]
            if s["Stage Attempt ID"] == 0: sub[str(s["Stage ID"])] = s["Submission Time"] / 1000; done[str(s["Stage ID"])] = s["Completion Time"] / 1000
        elif k == "SparkListenerExecutorAdded": added[e["Executor ID"]] = e["Timestamp"] / 1000
        elif k == "SparkListenerExecutorRemoved":
            if not any(x["executor"] == e["Executor ID"] for x in removed): removed.append({"executor": e["Executor ID"], "t": e["Timestamp"] / 1000, "reason": e["Removed Reason"]})
        elif k == "SparkListenerTaskEnd":
            t = e["Task Info"]; sid = str(e["Stage ID"]); ran[sid] = ran.get(sid, 0) + 1
            if e["Task End Reason"]["Reason"] != "Success":
                fails.append({"stage": e["Stage ID"], "index": t["Index"], "executor": t["Executor ID"], "reason": e["Task End Reason"]["Reason"], "ran_s": r3((t["Finish Time"] - t["Launch Time"]) / 1000)})
        elif k == "SparkListenerStageExecutorMetrics" and e["Executor ID"] != "driver":
            m = e["Executor Metrics"]; x = smet.setdefault(str(e["Stage ID"]), {"rss": 0, "heap": 0})
            x["rss"] = max(x["rss"], m["ProcessTreeJVMRSSMemory"]); x["heap"] = max(x["heap"], m["JVMHeapMemory"])
    stages = {}
    for sid, name in STAGES.items():
        s = ev["stages"][sid]
        stages[name] = {"stage_id": int(sid), "wall_s": s["wall_s"], "start_after_app_s": r3(sub[sid] - app0), "tasks_planned": ntask[sid], "tasks_run": ran.get(sid, 0),
                        "shuffle_write_gb": r3(s["shuffle_write_bytes"] / 1e9), "shuffle_read_gb": r3(s["shuffle_read_bytes"] / 1e9), "memory_spill_gb": r3(s["memory_spill_bytes"] / 1e9),
                        "disk_spill_gb": r3(s["disk_spill_bytes"] / 1e9), "gc_s": r3(s["gc_ms"] / 1000), "task_sum_s": s["task_sum_s"],
                        "executor_jvm_rss_peak_gib": r3(smet.get(sid, {}).get("rss", 0) / GIB), "executor_jvm_heap_peak_gib": r3(smet.get(sid, {}).get("heap", 0) / GIB), "node_mem": window(series, sub[sid], done[sid])}
    deaths = []
    for x in removed:
        if "killed by driver" in x["reason"].lower(): continue
        sid = next((s for s in sub if sub[s] <= x["t"] <= done[s]), None); h = host(ev["executors"][x["executor"]]["host"])
        lost = [f for f in fails if f["executor"] == x["executor"]]
        before = [(t, u) for t, u, _ in series.get(h, []) if x["t"] - 60 <= t <= x["t"]]
        nxt = min((t for i, t in added.items() if t > x["t"]), default=None)
        deaths.append({"executor": x["executor"], "host": h, "exit_143": "Exit status: 143" in x["reason"], "t_after_app_start_s": r3(x["t"] - app0), "executor_lifetime_s": r3(x["t"] - added[x["executor"]]),
                       "stage_id": int(sid) if sid else None, "stage": STAGES.get(sid), "s_into_stage": r3(x["t"] - sub[sid]) if sid else None, "stage_wall_s": ev["stages"][sid]["wall_s"] if sid else None,
                       "tasks_lost": len(lost), "lost_task_run_s": r3(sum(f["ran_s"] for f in lost)), "lost_task_stages": sorted({f["stage"] for f in lost}),
                       "replacement_added_after_s": r3(nxt - x["t"]) if nxt else None, "host_mem_used_last_60s_max_gib": r3(max(u for _, u in before)) if before else None,
                       "host_mem_total_gib": r3(series[h][0][2]) if h in series else None, "dead_executor_jvm_rss_peak_gib": ev["executor_peak_gib"][x["executor"]]["ProcessTreeJVMRSSMemory"],
                       "dead_executor_jvm_heap_peak_gib": ev["executor_peak_gib"][x["executor"]]["JVMHeapMemory"]})
    ex = {i: v for i, v in ev["executor_peak_gib"].items() if i != "driver"}; w = {n: v for n, v in d["node_usage"].items() if "-w-" in n}; t = d["timings"]
    return {"label": d["label"], "scale": d["args"]["data"].count("train_x") and int(d["args"]["data"].split("train_x")[1].split(".")[0]) or 1, "pack_key": d["args"]["pack_key"],
            "compute_s": r3(t["total_s"] - t["session_s"]), "worker_mem_peak_gib": {n: v["mem_used_peak_gib"] for n, v in sorted(w.items())}, "worker_mem_peak_max_gib": max(v["mem_used_peak_gib"] for v in w.values()),
            "worker_mem_total_gib": max(v["mem_total_gib"] for v in w.values()), "executor_jvm_rss_peak_max_gib": max(v["ProcessTreeJVMRSSMemory"] for v in ex.values()),
            "executor_jvm_heap_peak_max_gib": max(v["JVMHeapMemory"] for v in ex.values()), "executor_onheap_execution_peak_max_gib": max(v["OnHeapExecutionMemory"] for v in ex.values()),
            "disk_spill_gb": ev["totals"]["disk_spill_gb"], "memory_spill_gb": ev["totals"]["memory_spill_gb"], "gc_s": ev["totals"]["gc_s"], "task_time_s": ev["totals"]["task_time_s"],
            "stages": stages, "stage_resubmissions": resub, "failed_tasks": len(fails), "failed_task_run_s": r3(sum(f["ran_s"] for f in fails)), "executor_deaths": deaths}


runs = [one(p) for p in sorted(rglob("i2_w4_n2std2_x*_pack*_r*.json"))]
groups = {}
for r in runs: groups.setdefault(f"x{r['scale']}_pack{r['pack_key']}", []).append(r)
mean = lambda v: r3(st.mean(v)); S = {}
for g, v in sorted(groups.items()):
    s = {"n": len(v), "compute_mean_s": mean([r["compute_s"] for r in v]), "worker_mem_peak_max_gib_runs": [r["worker_mem_peak_max_gib"] for r in v],
         "executor_jvm_rss_peak_max_gib_runs": [r["executor_jvm_rss_peak_max_gib"] for r in v], "executor_jvm_heap_peak_max_gib_runs": [r["executor_jvm_heap_peak_max_gib"] for r in v],
         "disk_spill_gb_mean": mean([r["disk_spill_gb"] for r in v]), "memory_spill_gb_mean": mean([r["memory_spill_gb"] for r in v]), "gc_s_mean": mean([r["gc_s"] for r in v]),
         "task_time_s_mean": mean([r["task_time_s"] for r in v]), "executor_deaths_runs": [len(r["executor_deaths"]) for r in v], "stage_resubmissions_runs": [len(r["stage_resubmissions"]) for r in v],
         "failed_tasks_runs": [r["failed_tasks"] for r in v], "failed_task_run_s_runs": [r["failed_task_run_s"] for r in v], "stages": {}}
    for name in STAGES.values():
        q = lambda key: mean([r["stages"][name][key] for r in v])
        s["stages"][name] = {"wall_mean_s": q("wall_s"), "wall_runs_s": [r["stages"][name]["wall_s"] for r in v], "task_sum_mean_s": q("task_sum_s"), "shuffle_write_gb": q("shuffle_write_gb"), "memory_spill_gb": q("memory_spill_gb"),
                             "disk_spill_gb": q("disk_spill_gb"), "gc_s": q("gc_s"), "executor_jvm_rss_peak_gib_runs": [r["stages"][name]["executor_jvm_rss_peak_gib"] for r in v],
                             "node_used_max_gib_runs": [(r["stages"][name]["node_mem"] or {}).get("worker_used_max_gib") for r in v],
                             "node_used_mean_gib_runs": [(r["stages"][name]["node_mem"] or {}).get("worker_used_mean_gib") for r in v]}
    S[g] = s
D = {}
for k in sorted({r["scale"] for r in runs}):
    a, b = S[f"x{k}_packoff"], S[f"x{k}_packon"]
    D[f"x{k}"] = {"compute_s": r3(b["compute_mean_s"] - a["compute_mean_s"]), "stage_wall_s": {n: r3(b["stages"][n]["wall_mean_s"] - a["stages"][n]["wall_mean_s"]) for n in STAGES.values()},
                  "stage_task_sum_s": {n: r3(b["stages"][n]["task_sum_mean_s"] - a["stages"][n]["task_sum_mean_s"]) for n in STAGES.values()}}
notes = {"sources": "run JSONs results/batch/i2/i2_w4_n2std2_*.json, event logs results/eventlogs/<app_id>, node samples results/mem/<node>.csv (5 s interval)",
         "node_mem": "MemTotal - MemAvailable per worker, page cache not included", "node_mem_series_missing": "results/mem/otto-i2w-*.csv was overwritten when the cluster name was reused for the extra 4x runs, so per-stage node memory (null) and host memory before a death exist only for x4 r2 and r3; per-run node peaks come from the run JSONs and exist for all runs", "executor_peaks": "Spark executor metrics from the event log (polled, so short peaks can be missed)",
         "packed_minus_unpacked": "mean of packed runs minus mean of unpacked runs; negative = packed lower", "stage_names": {v: int(k) for k, v in STAGES.items()},
         "death_cost": "measured parts only: run time of the tasks lost with the executor and the gap until a replacement executor was added; no stage was resubmitted when stage_resubmissions is empty"}
json.dump({"notes": notes, "summary": S, "packed_minus_unpacked": D, "runs": [{k: v for k, v in r.items() if k != "stages"} for r in runs]}, open(rp("i2_memory.json"), "w"), indent=1)
for g, s in S.items():
    print(g, {k: v for k, v in s.items() if k != "stages"})
    for n, x in s["stages"].items(): print("   ", n, x)
print(json.dumps(D, indent=1))
for r in runs:
    for x in r["executor_deaths"]: print(r["label"], x)
