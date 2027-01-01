import os, re, sys, json, time, glob, shutil, argparse, subprocess, statistics, datetime
import polars as pl

ap = argparse.ArgumentParser()
ap.add_argument("--cores", type=int, nargs="+", default=[2, 4, 8])
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--partitions", type=int, default=8)
ap.add_argument("--live-speed", type=float, default=100.0)
ap.add_argument("--budget-h", type=float, default=4.0)
ap.add_argument("--max-postpone", type=int, default=3)
ap.add_argument("--t0", type=float, default=0)
ap.add_argument("--resume", action="store_true")
ap.add_argument("--smoke", action="store_true")
ap.add_argument("--summary-only", action="store_true")
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__)); RES = os.path.join(os.path.dirname(HERE), "results", "streaming"); PY = sys.executable
PRE = "f7smoke" if a.smoke else "f7_cores"
REF_RUN = "d1_100x"; REF_PQ = os.path.join(a.root, "f7_ref_d1_100x.parquet")
T0 = a.t0 or time.time(); ERRORS = {}
DEC = os.path.join(a.root, f"{PRE}_decisions.jsonl"); STP = os.path.join(a.root, f"{PRE}_stopped.json")
STOPPED = json.load(open(STP)) if os.path.exists(STP) else {}


def stop_cfg(cfg, why):
    STOPPED[cfg] = why; json.dump(STOPPED, open(STP, "w"))
now = lambda: datetime.datetime.now().isoformat(timespec="seconds")


def log(m):
    print(f"{now()} {m}", flush=True)


def decide(m):
    open(DEC, "a").write(json.dumps({"time": now(), "decision": m}) + "\n"); log("DECISION " + m)


def sh(c):
    return subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()


def power():
    batt = sh("pmset -g batt"); lpm = sh("pmset -g | grep lowpowermode")
    return {"time": now(), "pmset_batt": batt, "lowpowermode": lpm, "on_ac": "AC Power" in batt, "low_power_mode": not re.search(r"lowpowermode\s+0", lpm), "ok": "AC Power" in batt and bool(re.search(r"lowpowermode\s+0", lpm))}


def ps():
    out = []
    for line in sh("ps -Ao pid=,ppid=,pcpu=,rss=,command=").splitlines():
        p = line.split(None, 4)
        if len(p) == 5: out.append({"pid": int(p[0]), "ppid": int(p[1]), "cpu": float(p[2]), "rss_kb": int(p[3]), "cmd": p[4]})
    return out


def tree(procs, root):
    kids = {}
    for p in procs: kids.setdefault(p["ppid"], []).append(p["pid"])
    seen, todo = set(), [root]
    while todo:
        x = todo.pop()
        if x not in seen: seen.add(x); todo += kids.get(x, [])
    return seen


def busy():
    procs = ps(); mine = tree(procs, os.getpid())
    return [{"pid": p["pid"], "cpu_pct": p["cpu"], "cmd": p["cmd"][:90]} for p in procs if p["cpu"] > 50 and p["pid"] not in mine and not p["cmd"].startswith("ps ") and not re.search("Virtualization.VirtualMachine|com.docker", p["cmd"])]


def reference():
    if not os.path.exists(REF_PQ):
        (pl.scan_parquet(os.path.join(a.root, REF_RUN, "deltas", "**", "*.parquet")).group_by("aid_a", "aid_b").agg(pl.col("n").sum().alias("n_ref")).collect().write_parquet(REF_PQ))
    ref = pl.read_parquet(REF_PQ); eq = json.load(open(os.path.join(RES, "d1_equality.json")))
    got = {"pairs_total": int(ref["n_ref"].sum()), "distinct_keys": ref.height}
    assert eq["runs"][REF_RUN]["equal"] and got == {k: eq["reference"][k] for k in got}, f"reference mismatch {got} vs {eq['reference']}"
    return ref, {"source": f"deltas of run {REF_RUN} under ~/data/otto/streaming, which results/d1_equality.json reports equal to the Polars reference", **got}


def fingerprint(ref, run_dir):
    d = pl.scan_parquet(os.path.join(run_dir, "deltas", "**", "*.parquet")).group_by("aid_a", "aid_b").agg(pl.col("n").sum()).collect()
    j = ref.join(d, on=["aid_a", "aid_b"], how="full", coalesce=True)
    only_ref = j.filter(pl.col("n").is_null()).height; only_run = j.filter(pl.col("n_ref").is_null()).height
    diff = j.filter(pl.col("n").is_not_null() & pl.col("n_ref").is_not_null() & (pl.col("n") != pl.col("n_ref"))).height
    return {"pairs_total": int(d["n"].sum()), "distinct_keys": d.height, "keys_count_differs": diff, "keys_only_in_reference": only_ref, "keys_only_in_run": only_run,
            "equal": only_ref == 0 and only_run == 0 and diff == 0 and int(d["n"].sum()) == int(ref["n_ref"].sum())}


def run(cores, parts, mode, rep, ref):
    cfg = f"c{cores}_p{parts}"; name = f"{PRE}_{cfg}_{mode}_r{rep}"; out = os.path.join(RES, f"{name}.json")
    if cfg in STOPPED: log(f"skip {name}: config stopped ({STOPPED[cfg]})"); return
    if os.path.exists(out): log(f"skip {name}: result exists"); return
    if time.time() - T0 > a.budget_h * 3600: decide(f"{name} not started: total time passed {a.budget_h:g} h"); return
    pw = power(); pw_wait = 0
    if not pw["ok"]:
        decide(f"{name}: power state not ok (on_ac={pw['on_ac']}, low_power_mode={pw['low_power_mode']}); waiting 10 min and retrying once")
        time.sleep(600); pw_wait = 600; pw = power()
        if not pw["ok"]:
            decide(f"{name}: power state still not ok after 10 min; stopping all runs"); raise SystemExit(3)
    waited = 0; b = busy(); seen = []
    while b and waited < 60 * a.max_postpone:
        seen += [x for x in b if x["pid"] not in {y["pid"] for y in seen}]
        time.sleep(60); waited += 60; b = busy()
    if seen: decide(f"{name}: postponed {waited} s because of busy processes {[(x['cmd'][-40:], x['cpu_pct']) for x in seen]}; " + (f"still busy after {a.max_postpone} postponements in a row, run started and flagged" if b else "machine idle again"))
    tag = "f7tmp"; bname = f"{tag}_s{20 if a.smoke else 100}_{'cap' if mode == 'cap' else f'{a.live_speed:g}x'}_r1"; run_dir = os.path.join(a.root, bname)
    cmd = [PY, os.path.join(HERE, "bench.py"), "--tag", tag, "--speeds", "0" if mode == "cap" else f"{a.live_speed:g}", "--mods", "20" if a.smoke else "100", "--reps", "1",
           "--cores", str(cores), "--partitions", str(parts), "--keep", "--root", a.root] + (["--hours", "1"] if a.smoke else [])
    log(f"start {name}: {' '.join(cmd[1:])}")
    t = time.time(); blog = open(os.path.join(a.root, f"{name}.bench.log"), "w"); p = subprocess.Popen(cmd, stdout=blog, stderr=blog, cwd=HERE)
    peak = {"total_mb": 0}; samples = 0
    while p.poll() is None:
        procs = ps(); sj = [x for x in procs if "stream_job.py" in x["cmd"] and x["pid"] in tree(procs, p.pid)]
        if sj:
            ids = tree(procs, min(x["pid"] for x in sj)); mem = [x for x in procs if x["pid"] in ids]; samples += 1
            tot = sum(x["rss_kb"] for x in mem) / 1024
            if tot > peak["total_mb"]:
                peak = {"total_mb": round(tot), "jvm_mb": round(sum(x["rss_kb"] for x in mem if "java" in x["cmd"].split()[0]) / 1024),
                        "python_mb": round(sum(x["rss_kb"] for x in mem if "java" not in x["cmd"].split()[0]) / 1024), "processes": len(mem), "s_after_start": round(time.time() - t)}
        time.sleep(2)
    wall = time.time() - t; pw2 = power(); bjson = os.path.join(RES, f"{bname}.json")
    if p.returncode != 0 or not os.path.exists(bjson):
        tail = sh(f"tail -5 '{blog.name}'"); ERRORS.setdefault(cfg, []).append({"run": name, "returncode": p.returncode, "log_tail": tail[-600:]}); log(f"FAILED {name} rc={p.returncode}: {tail[-300:]}")
        if len(ERRORS[cfg]) >= 2: stop_cfg(cfg, "bench failed twice"); decide(f"config {cfg} stopped: bench failed twice")
        subprocess.run([PY, "-c", "pass"]); shutil.rmtree(run_dir, ignore_errors=True)
        for f in glob.glob(os.path.join(RES, f"{tag}_*")): os.remove(f)
        return
    R = json.load(open(bjson)); R["bench_run_name"] = R["run"]; R["run"] = name
    fp = None if a.smoke else fingerprint(ref, run_dir)
    R.update({"experiment": "F7 cores", "spark_master": f"local[{cores}]", "shuffle_partitions": 8, "bench_wall_s": round(wall, 1), "power_before": pw, "power_after": pw2, "power_wait_s": pw_wait,
              "busy_postponed_s": waited, "busy_processes_seen": seen, "busy_at_start": b,
              "peak_rss": dict(peak, samples=samples, note="sum of RSS over the stream_job.py process tree (Python driver, JVM, Python workers), sampled every 2 s with ps; Kafka runs in Docker and is not included"),
              "fingerprint_vs_reference": fp})
    json.dump(R, open(out, "w"), indent=1)
    for suf in ("stream", "producer"): os.replace(os.path.join(RES, f"{bname}_{suf}.json"), os.path.join(RES, f"{name}_{suf}.json"))
    for f in glob.glob(os.path.join(RES, f"{tag}_*")): os.remove(f)
    shutil.rmtree(run_dir, ignore_errors=True)
    lat = R.get("latency_kafka_to_delta") or {}
    log(f"done {name}: capacity {R['capacity_events_per_s']} ev/s, wall rate {R['processed_events_per_s_wall']}, batch median {R['batch_ms_median']} p95 {R['batch_ms_p95']} ms, latency mean {lat.get('mean_s')} p95 {lat.get('p95_s')}, "
        f"peak rss {peak['total_mb']} MB, load_flag {R['load_flag']}, fingerprint equal {fp and fp['equal']}, sustained {R.get('sustained')}")
    if fp and not fp["equal"]: stop_cfg(cfg, f"fingerprint differs in {name}"); decide(f"config {cfg} stopped: pair counts differ from the reference in {name}: {fp}")
    if not pw2["ok"]: decide(f"{name}: power state not ok after the run (on_ac={pw2['on_ac']}, low_power_mode={pw2['low_power_mode']}); run kept and flagged")


def summary(ref_info, f5):
    runs = [json.load(open(f)) for f in sorted(glob.glob(os.path.join(RES, f"{PRE}_c*_p*_*_r?.json")))]
    ms = lambda v: {"mean": round(statistics.mean(v), 1), "std": round(statistics.stdev(v), 1) if len(v) > 1 else None, "runs": v, "n": len(v)} if v else None
    cap = {}; live = {}
    for r in runs:
        (cap if r["speed"] == 0 else live).setdefault((r["cores"], r["kafka_partitions"]), []).append(r)
    rows = []
    for (c, p), v in sorted(cap.items(), key=lambda x: (x[0][1] != a.partitions, x[0][0])):
        rows.append({"cores": c, "spark_master": f"local[{c}]", "kafka_partitions": p, "capacity_events_per_s": ms([r["capacity_events_per_s"] for r in v]), "batch_ms_median": ms([r["batch_ms_median"] for r in v]),
                     "batch_ms_p95": ms([r["batch_ms_p95"] for r in v]), "peak_rss_mb": ms([r["peak_rss"]["total_mb"] for r in v]), "fingerprint_equal_runs": [r["fingerprint_vs_reference"]["equal"] for r in v], "rows_dropped_by_watermark_runs": [r["rows_dropped_by_watermark"] for r in v],
                     "runs_with_bench_load_flag": [r["run"] for r in v if r["load_flag"]], "runs_started_while_busy": [r["run"] for r in v if r["busy_at_start"]], "capacity_vs_real_peak": round(statistics.mean(r["capacity_events_per_s"] for r in v) / 549.0, 2)})
    main = [r for r in rows if r["kafka_partitions"] == a.partitions]
    if main:
        base = min(main, key=lambda r: r["cores"])
        for r in main:
            r["speedup_vs_local%d" % base["cores"]] = round(r["capacity_events_per_s"]["mean"] / base["capacity_events_per_s"]["mean"], 2)
            r["efficiency"] = round(r["capacity_events_per_s"]["mean"] / base["capacity_events_per_s"]["mean"] / (r["cores"] / base["cores"]), 2)
    lrows = [{"cores": c, "kafka_partitions": p, "speed": v[0]["speed"], "n": len(v), "offered_events_per_s": [r["offered_events_per_s"] for r in v], "sustained": [r["sustained"] for r in v],
              "batch_ms_median": [r["batch_ms_median"] for r in v], "batch_ms_p95": [r["batch_ms_p95"] for r in v], "batches_over_trigger_pct": [r["batches_over_trigger_pct"] for r in v],
              "latency_kafka_to_delta_mean_s": [r["latency_kafka_to_delta"]["mean_s"] for r in v], "latency_kafka_to_delta_p95_s": [r["latency_kafka_to_delta"]["p95_s"] for r in v],
              "latency_kafka_to_delta_max_s": [r["latency_kafka_to_delta"]["max_s"] for r in v], "catch_up_after_producer_end_s": [r["catch_up_after_producer_end_s"] for r in v],
              "peak_rss_mb": [r["peak_rss"]["total_mb"] for r in v], "fingerprint_equal_runs": [r["fingerprint_vs_reference"]["equal"] for r in v],
              "runs_with_load_flag": [r["run"] for r in v if r["load_flag"] or r["busy_at_start"]]} for (c, p), v in sorted(live.items())]
    p8 = [r for r in runs if r["kafka_partitions"] == 8]
    findings = [{"finding": "watermark loss on the 8-partition test topic in backlog (capacity) runs",
                 "measured": [{"run": r["run"], "cores": r["cores"], "rows_dropped_by_watermark": r["rows_dropped_by_watermark"], "input_rows": r["input_rows"], "pairs_total": r["pairs_total"],
                               "reference_pairs_total": ref_info["pairs_total"], "fingerprint": r["fingerprint_vs_reference"], "capacity_events_per_s": r["capacity_events_per_s"]} for r in p8],
                 "same_night_control": "f7_cores_c4_p4_cap_r1 (original 4-partition layout): rows dropped 0, counts equal to the reference",
                 "explanation_not_measured": "likely cause (Muhammed, 02:07): the watermark is global, the 8 partitions of a preloaded topic are read unevenly in event time, and events of a partition that lags more than the 10 minute watermark delay are dropped as late; this was not isolated by a separate test",
                 "deviation": "the plan asked for an 8-partition topic; after this result the 8-partition topic was dropped and the core sweep (local[2], local[4], local[8], 3 reps each) runs on the original 4-partition layout, "
                              "as instructed by Muhammed at 02:07. spark.sql.shuffle.partitions stays 8 in every run (fixed in stream_job.py), so the stateful stage has 8 tasks; the Kafka read stage has 4 tasks. "
                              "Every run starts with a new topic and an empty checkpoint (stream_job.py deletes the run directory). Stream logic and the watermark setting were not changed. "
                              "The 8-partition runs are kept as diagnostics and are not part of the speedup table."}] if p8 else []
    S = {"experiment": "F7: stream throughput vs Spark local cores", "written": now(), "elapsed_h": round((time.time() - T0) / 3600, 2), "f5_settings": f5, "reference": ref_info,
         "notes": {"machine": f"{sh('sysctl -n machdep.cpu.brand_string')}: {sh('sysctl -n hw.perflevel0.physicalcpu')} performance + {sh('sysctl -n hw.perflevel1.physicalcpu')} efficiency cores, {int(sh('sysctl -n hw.memsize')) // 2**30} GB RAM; "
                              "local[8] has more threads than performance cores; Kafka (Docker container otto-kafka), the producer and Spark share this machine",
                   "throughput": "capacity_events_per_s = input rows / sum of micro-batch times, backlog run with maxOffsetsPerTrigger 10000 (same as F5 capacity)",
                   "latency": "Kafka-to-delta latency is only defined for live replay; a backlog run has no meaningful arrival time, so capacity runs have no latency value",
                   "efficiency": f"speedup divided by the ratio of cores, both relative to the smallest core count measured on the {a.partitions}-partition topic",
                   "only_changed": "Spark master local[N]; shuffle partitions stay 8 (fixed in stream_job.py), driver memory 4g, slice and key unchanged"},
         "findings": findings, "capacity": rows, "live_replay": lrows, "stopped_configs": STOPPED, "errors": ERRORS, "decisions": list({d["decision"]: d for d in reversed([json.loads(l) for l in open(DEC)])}.values())[::-1] if os.path.exists(DEC) else []}
    json.dump(S, open(os.path.join(RES, f"{PRE}_summary.json"), "w"), indent=1)
    print("cores | partitions | capacity ev/s mean +- std | speedup | efficiency | batch median ms | batch p95 ms | peak RSS MB")
    for r in rows:
        k = next((x for x in r if x.startswith("speedup")), None); c = r["capacity_events_per_s"]
        print(f"{r['cores']} | {r['kafka_partitions']} | {c['mean']} +- {c['std']} (n={c['n']}) | {r.get(k)} | {r.get('efficiency')} | {r['batch_ms_median']['mean']} | {r['batch_ms_p95']['mean']} | {r['peak_rss_mb']['mean']}")
    for r in lrows: print("live", json.dumps(r))


if __name__ == "__main__":
    f5r = [json.load(open(f)) for f in sorted(glob.glob(os.path.join(RES, "f5_s100_cap_r?.json")))]
    f5 = {"source": "results/f5_s100_cap_r1..3.json and stream_job.py", "spark_master": f"local[{f5r[0]['cores']}]", "shuffle_partitions": 8, "kafka_topic_partitions": f5r[0]["kafka_partitions"],
          "trigger": "availableNow (back-to-back batches)", "max_offsets_per_trigger": f5r[0]["max_offsets_per_trigger"], "driver_mem": f5r[0]["driver_mem"], "slice": f5r[0]["slice"],
          "message_key": "session id", "capacity_events_per_s_runs": [r["capacity_events_per_s"] for r in f5r], "batch_ms_median_runs": [r["batch_ms_median"] for r in f5r]}
    ref, ref_info = (None, None) if a.smoke else reference()
    if not a.summary_only and a.resume: log(f"resume: partitions {a.partitions}, cores {a.cores}, stopped {STOPPED}")
    if not a.summary_only and not a.resume:
        log(f"F5 settings: {json.dumps({k: v for k, v in f5.items() if k != 'slice'})}")
        if f5["kafka_topic_partitions"] < 8:
            decide(f"F5 topic has {f5['kafka_topic_partitions']} partitions (< 8): every F7 run uses a new test topic with {a.partitions} partitions, same data slice and same key (session id), created and deleted by bench.py; "
                   f"existing topics are not touched. The F5 setting (local[{f5r[0]['cores']}]) on the new topic is covered by the local[{f5r[0]['cores']}] runs; one extra run with the original F5 topic layout "
                   f"({f5['kafka_topic_partitions']} partitions) is added as a same-night control.")
        decide("Kafka-to-delta latency cannot be measured in a backlog (capacity) run, so each core count also gets one live replay run at 100x (full day) for latency; throughput comes from the capacity runs.")
        decide("Power rule read as: must be on AC power ('AC Power' in pmset -g batt) and lowpowermode 0; 'AC attached; not charging' with a nearly full battery counts as on AC.")
        decide(f"Busy rule (changed by Muhammed at 02:00): the Docker VM runs Kafka and is not counted as outside load; another unrelated process above 50% CPU postpones the run by 60 s; after {a.max_postpone} postponements in a row the run starts and is flagged. bench.py keeps its own idle check (waits up to 300 s on load average > 3 or a busy process, Docker VM included) and its load_flag is unchanged.")
    if not a.summary_only:
        try:
            if a.smoke: run(2, a.partitions, "cap", 1, None)
            else:
                run(f5r[0]["cores"], f5["kafka_topic_partitions"], "cap", 1, ref)
                for rep in range(1, a.reps + 1):
                    order = a.cores[(rep - 1) % len(a.cores):] + a.cores[:(rep - 1) % len(a.cores)]
                    for c in order: run(c, a.partitions, "cap", rep, ref)
                for c in a.cores: run(c, a.partitions, "live", 1, ref)
        except SystemExit as e:
            log(f"stopped early: {e}")
    if not a.smoke: summary(ref_info, f5)
    log("F7 DONE")
