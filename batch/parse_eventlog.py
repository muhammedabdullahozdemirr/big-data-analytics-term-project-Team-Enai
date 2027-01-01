import json, sys, os, glob, statistics

MEM_KEYS = ("JVMHeapMemory", "JVMOffHeapMemory", "OnHeapExecutionMemory", "OnHeapStorageMemory", "OffHeapExecutionMemory",
            "ProcessTreeJVMRSSMemory", "ProcessTreePythonRSSMemory", "ProcessTreeOtherRSSMemory")

def find_log(d, app_id):
    c = [f for f in glob.glob(os.path.join(d, app_id + "*")) if os.path.isfile(f) and not f.endswith(".inprogress")]
    if not c: raise FileNotFoundError(f"no event log for {app_id} in {d}")
    return c[0]

def parse(path):
    st, execs, peak, jobs, app = {}, {}, {}, {}, {}
    def upd(eid, m):
        p = peak.setdefault(str(eid), {})
        for k in MEM_KEYS:
            if k in m: p[k] = max(p.get(k, 0), m[k])
    cache = {}; blocks = {}
    for line in open(path):
        e = json.loads(line); ev = e["Event"]
        if ev == "SparkListenerApplicationStart": app["start"] = e["Timestamp"]
        elif ev == "SparkListenerApplicationEnd": app["end"] = e["Timestamp"]
        elif ev == "SparkListenerExecutorAdded":
            execs[str(e["Executor ID"])] = {"host": e["Executor Info"]["Host"], "cores": e["Executor Info"]["Total Cores"], "added_epoch": round(e["Timestamp"] / 1000, 1)}
        elif ev == "SparkListenerExecutorRemoved":
            if str(e["Executor ID"]) in execs: execs[str(e["Executor ID"])]["removed_epoch"] = round(e["Timestamp"] / 1000, 1)
        elif ev == "SparkListenerJobStart": jobs[e["Job ID"]] = {"start": e["Submission Time"], "stages": e.get("Stage IDs", [])}
        elif ev == "SparkListenerJobEnd": jobs[e["Job ID"]]["end"] = e["Completion Time"]
        elif ev == "SparkListenerStageCompleted":
            i = e["Stage Info"]; s = st.setdefault(i["Stage ID"], {"dur": [], "sw": 0, "sr": 0, "spm": 0, "spd": 0, "in": 0, "gc": 0})
            s["name"] = i["Stage Name"][:60]; s["wall_ms"] = i.get("Completion Time", 0) - i.get("Submission Time", 0); s["num_tasks"] = i["Number of Tasks"]
        elif ev == "SparkListenerTaskEnd":
            s = st.setdefault(e["Stage ID"], {"dur": [], "sw": 0, "sr": 0, "spm": 0, "spd": 0, "in": 0, "gc": 0})
            ti = e["Task Info"]; m = e.get("Task Metrics") or {}
            s["dur"].append(ti["Finish Time"] - ti["Launch Time"])
            s["sw"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
            r = m.get("Shuffle Read Metrics", {}); s["sr"] += r.get("Remote Bytes Read", 0) + r.get("Local Bytes Read", 0)
            s["spm"] += m.get("Memory Bytes Spilled", 0); s["spd"] += m.get("Disk Bytes Spilled", 0)
            s["in"] += m.get("Input Metrics", {}).get("Bytes Read", 0); s["gc"] += m.get("JVM GC Time", 0)
            if e.get("Task Executor Metrics"): upd(ti["Executor ID"], e["Task Executor Metrics"])
        elif ev == "SparkListenerBlockUpdated":
            u = e["Block Updated Info"]; bid = u["Block ID"]
            if bid.startswith("rdd_"):
                key = (bid, u["Block Manager ID"]["Executor ID"]); old = blocks.get(key, (0, 0)); new = (u["Memory Size"], u["Disk Size"])
                if old[0] > 0 and new[0] == 0: cache["evicted_from_memory"] = cache.get("evicted_from_memory", 0) + 1
                blocks[key] = new; m_ = sum(v[0] for v in blocks.values()); d_ = sum(v[1] for v in blocks.values())
                cache["peak_memory_bytes"] = max(cache.get("peak_memory_bytes", 0), m_); cache["peak_disk_bytes"] = max(cache.get("peak_disk_bytes", 0), d_)
                cache["peak_blocks"] = max(cache.get("peak_blocks", 0), sum(1 for v in blocks.values() if v[0] + v[1] > 0))
                cache["peak_blocks_on_disk"] = max(cache.get("peak_blocks_on_disk", 0), sum(1 for v in blocks.values() if v[1] > 0))
        elif ev == "SparkListenerStageExecutorMetrics": upd(e["Executor ID"], e["Executor Metrics"])
        elif ev == "SparkListenerExecutorMetricsUpdate" and e.get("Executor Metrics Updated"):
            for u in e["Executor Metrics Updated"]: upd(e["Executor ID"], u["Executor Metrics"])
    stages = {}
    for k, s in sorted(st.items()):
        d = s["dur"] or [0]; med = statistics.median(d)
        stages[str(k)] = {"name": s.get("name"), "tasks": len(s["dur"]), "wall_s": round(s.get("wall_ms", 0) / 1000, 2), "task_sum_s": round(sum(d) / 1000, 1),
                          "task_max_ms": max(d), "task_median_ms": med, "max_over_median": round(max(d) / max(med, 1), 2),
                          "shuffle_write_bytes": s["sw"], "shuffle_read_bytes": s["sr"], "memory_spill_bytes": s["spm"], "disk_spill_bytes": s["spd"],
                          "input_bytes": s["in"], "gc_ms": s["gc"]}
    tot = lambda k: sum(v[k] for v in stages.values())
    worst = max(stages.values(), key=lambda v: v["task_sum_s"]) if stages else {}
    gib = lambda x: round(x / 2**30, 3)
    return {"path": path, "app_wall_s": round((app.get("end", 0) - app.get("start", 0)) / 1000, 1), "executors": execs,
            "jobs": {str(k): {"wall_s": round((v.get("end", v["start"]) - v["start"]) / 1000, 2), "stages": v["stages"]} for k, v in sorted(jobs.items())},
            "stages": stages, "cache": cache,
            "totals": {"shuffle_write_gb": round(tot("shuffle_write_bytes") / 1e9, 3), "shuffle_read_gb": round(tot("shuffle_read_bytes") / 1e9, 3),
                       "memory_spill_gb": round(tot("memory_spill_bytes") / 1e9, 3), "disk_spill_gb": round(tot("disk_spill_bytes") / 1e9, 3),
                       "task_time_s": round(tot("task_sum_s"), 1), "gc_s": round(tot("gc_ms") / 1000, 1),
                       "heaviest_stage_max_over_median": worst.get("max_over_median"), "heaviest_stage_task_max_ms": worst.get("task_max_ms"),
                       "heaviest_stage_task_median_ms": worst.get("task_median_ms")},
            "executor_peak_gib": {eid: {k: gib(v) for k, v in p.items()} for eid, p in sorted(peak.items())},
            "peak_summary_gib": {k: gib(max((p.get(k, 0) for p in peak.values()), default=0)) for k in MEM_KEYS}}

if __name__ == "__main__":
    r = parse(sys.argv[1])
    if len(sys.argv) > 2:
        base = json.load(open(sys.argv[2])) if os.path.exists(sys.argv[2]) else {}
        base["eventlog"] = r
        if "timings" in base and r["executors"]:
            base["executor_warmup_s"] = round(max(v["added_epoch"] for v in r["executors"].values()) - (base["t_start_epoch"] + base["timings"]["session_s"]), 1)
            evs = sorted([(v["added_epoch"], 1) for v in r["executors"].values()] + [(v["removed_epoch"], -1) for v in r["executors"].values() if "removed_epoch" in v])
            n = 0; curve = []
            for t, d in evs: n += d; curve.append((t, n))
            target = max(c for _, c in curve); base["executor_target"] = target
            base["executor_warmup_target_s"] = round(next(t for t, c in curve if c == target) - (base["t_start_epoch"] + base["timings"]["session_s"]), 1)
        json.dump(base, open(sys.argv[2], "w"), indent=1)
    print(json.dumps({k: r[k] for k in ("app_wall_s", "totals", "peak_summary_gib")}, indent=1))
