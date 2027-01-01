import os, re, sys, json, time, shutil, argparse, subprocess, statistics, datetime
import numpy as np
from slices import load_slice, PQ

ap = argparse.ArgumentParser()
ap.add_argument("--tag", default="f5")
ap.add_argument("--speeds", type=float, nargs="+", default=[10, 100])
ap.add_argument("--mods", type=int, nargs="+", default=[20, 100])
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--start-h", type=float, default=0.0)
ap.add_argument("--hours", type=float, default=24.0)
ap.add_argument("--trigger-s", type=float, default=5.0)
ap.add_argument("--capacity-max-offsets", type=int, default=10000)
ap.add_argument("--real-peak", type=float, default=549.0)
ap.add_argument("--refresh-json", nargs="*", default=[])
ap.add_argument("--driver-mem", default="4g")
ap.add_argument("--cores", type=int, default=4)
ap.add_argument("--partitions", type=int, default=4)
ap.add_argument("--strict", action="store_true")
ap.add_argument("--keep", action="store_true")
ap.add_argument("--dry-run", action="store_true")
ap.add_argument("--summary-only", action="store_true")
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(os.path.dirname(HERE), "results", "streaming")
PY = sys.executable
BROKER = "localhost:9092"
TRIG_MS = a.trigger_s * 1000
LOAD_MAX = 3.0
SWAP0 = None


def sh(c):
    return subprocess.run(c, shell=True, capture_output=True, text=True).stdout


def machine(own_load=False):
    used = float(re.search(r"used = ([\d.]+)M", sh("sysctl -n vm.swapusage")).group(1))
    free = int(re.search(r"(\d+)%", sh("memory_pressure | tail -1")).group(1))
    procs = []
    for line in sh("ps -Ao pid=,pcpu=,rss=,comm=").splitlines():
        p = line.split(None, 3)
        if len(p) == 4 and int(p[0]) != os.getpid(): procs.append({"pid": int(p[0]), "cpu_pct": float(p[1]), "rss_mb": round(int(p[2]) / 1024), "cmd": p[3][-60:]})
    heavy = [p for p in procs if p["cpu_pct"] > 50 or (p["rss_mb"] > 1000 and re.search("python|java", p["cmd"], re.I))]
    load1 = os.getloadavg()[0]
    warn = ([f"load average {load1:.2f} > {LOAD_MAX:g}"] if load1 > LOAD_MAX and not own_load else []) + ([f"free memory {free}% < 30%"] if free < 30 else []) + \
           [f"busy process pid {p['pid']} ({p['cmd']}): cpu {p['cpu_pct']}%, rss {p['rss_mb']} MB" for p in heavy]
    return {"time": datetime.datetime.now().isoformat(timespec="seconds"), "load_avg_1m_5m_15m": [round(x, 2) for x in os.getloadavg()],
            "cpu_pct_sum_all_processes": round(sum(p["cpu_pct"] for p in procs), 1), "memory_free_pct": free, "swap_used_mb": used,
            "top_cpu": sorted(procs, key=lambda p: -p["cpu_pct"])[:5], "top_rss": sorted(procs, key=lambda p: -p["rss_mb"])[:5], "warnings": warn}


def topics(*args):
    return subprocess.run(["docker", "exec", "otto-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BROKER, *args], capture_output=True, text=True)


def kafka_ts(topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": BROKER, "group.id": f"bench_{time.time()}", "enable.auto.commit": False})
    out = {}
    for p in c.list_topics(topic).topics[topic].partitions:
        hi = c.get_watermark_offsets(TopicPartition(topic, p))[1]
        arr = np.zeros(hi, dtype=np.int64); n = idle = 0
        c.assign([TopicPartition(topic, p, 0)])
        while n < hi and idle < 5:
            ms = c.consume(20000, timeout=5)
            idle = 0 if ms else idle + 1
            for m in ms: arr[m.offset()] = m.timestamp()[1]; n += 1
        assert n == hi, f"partition {p}: read {n} of {hi}"
        out[p] = arr
    c.close()
    return out


def iso_ms(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000


def pct(x, q):
    x = sorted(x)
    return x[min(len(x) - 1, int(q * len(x)))] if x else None


def dir_mb(d):
    return round(sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs) / 1e6, 1)


def latency(topic, batches):
    ts = kafka_ts(topic)
    prev = {p: 0 for p in ts}; lat = []
    for b in sorted(batches, key=lambda b: b["batchId"]):
        done = iso_ms(b["timestamp"]) + b["triggerExecution_ms"]
        for p in ts:
            e = b["endOffset"][topic][str(p)]
            lat.append(done - ts[p][prev[p]:e]); prev[p] = e
    lat = np.concatenate(lat) / 1000
    return {"events": int(lat.size), "mean_s": round(float(lat.mean()), 3), "p50_s": round(float(np.percentile(lat, 50)), 3),
            "p95_s": round(float(np.percentile(lat, 95)), 3), "p99_s": round(float(np.percentile(lat, 99)), 3), "max_s": round(float(lat.max()), 3)}


def name_of(mod, speed, rep):
    return f"{a.tag}_s{mod}_{'cap' if speed == 0 else f'{speed:g}x'}_r{rep}"


def run_one(mod, speed, rep, n_events):
    name = name_of(mod, speed, rep); topic = f"otto_{name}_{int(time.time())}"
    run_dir = os.path.join(a.root, name)
    sj, pj = os.path.join(RES, f"{name}_stream.json"), os.path.join(RES, f"{name}_producer.json")
    for f in (sj, pj):
        if os.path.exists(f): os.remove(f)
    global SWAP0
    before = machine(); waited = 0
    while before["warnings"] and waited < 300:
        time.sleep(30); waited += 30; before = machine()
    if SWAP0 is None: SWAP0 = before["swap_used_mb"]
    if before["swap_used_mb"] - SWAP0 > 1500: sys.exit(f"swap grew {SWAP0} -> {before['swap_used_mb']} MB, stopping")
    for w in before["warnings"]: print(f"WARNING before {name}: {w}", flush=True)
    if a.strict and before["warnings"]: sys.exit("machine is not idle (--strict)")
    assert topics("--create", "--topic", topic, "--partitions", str(a.partitions), "--replication-factor", "1").returncode == 0
    prod = [PY, os.path.join(HERE, "producer.py"), "--topic", topic, "--out", pj, "--speed", str(speed), "--start-h", str(a.start_h), "--hours", str(a.hours), "--mod", str(mod)]
    strm = [PY, os.path.join(HERE, "stream_job.py"), "--topic", topic, "--run", name, "--out", sj, "--driver-mem", a.driver_mem, "--cores", str(a.cores), "--root", a.root]
    log = open(os.path.join(a.root, f"{name}.log"), "w")
    if speed > 0:
        st = subprocess.Popen(strm + ["--expect", str(n_events), "--trigger", f"{a.trigger_s:g} seconds", "--timeout-s", str(a.hours * 3600 / speed * 4 + 900)], stdout=log, stderr=log)
        t = time.time()
        while not os.path.exists(os.path.join(run_dir, "checkpoint", "metadata")):
            assert st.poll() is None and time.time() - t < 180, "stream did not start"
            time.sleep(0.5)
        assert subprocess.run(prod, stdout=log, stderr=log).returncode == 0
        assert st.wait() == 0
    else:
        assert subprocess.run(prod, stdout=log, stderr=log).returncode == 0
        assert subprocess.run(strm + ["--trigger", "available", "--max-offsets", str(a.capacity_max_offsets)], stdout=log, stderr=log).returncode == 0
    time.sleep(10)
    after = machine(own_load=True)
    for w in after["warnings"]: print(f"WARNING after {name}: {w}", flush=True)
    S, P = json.load(open(sj)), json.load(open(pj))
    B = S["batches"]
    ms = [b["triggerExecution_ms"] for b in B]
    first, last = iso_ms(B[0]["timestamp"]), iso_ms(B[-1]["timestamp"]) + B[-1]["triggerExecution_ms"]
    R = {"run": name, "mode": "capacity (backlog, back-to-back batches)" if speed == 0 else "live replay", "speed": speed, "session_mod_lt": mod, "rep": rep,
         "slice": P["slice"], "trigger_s": None if speed == 0 else a.trigger_s, "max_offsets_per_trigger": S["max_offsets_per_trigger"],
         "cores": a.cores, "kafka_partitions": a.partitions, "driver_mem": a.driver_mem, "machine_before": before, "machine_after": after,
         "machine_note": f"before: warns on load average > {LOAD_MAX:g}, free memory < 30%, other busy processes (waited {waited} s for idle); after: taken 10 s after the run, load average includes this run",
         "load_flag": bool(before["warnings"] or after["warnings"]),
         "swap_growth_mb": round(after["swap_used_mb"] - before["swap_used_mb"], 1),
         "input_rows": S["input_rows"], "rows_dropped_by_watermark": S["rows_dropped_by_watermark"], "pairs_total": S["pairs_total"],
         "offered_events_per_s": P["produced_events_per_s"] if speed > 0 else None,
         "processed_events_per_s_wall": round(S["input_rows"] / ((last - first) / 1000), 1),
         "capacity_events_per_s": round(S["input_rows"] / (sum(ms) / 1000), 1),
         "batches": len(B), "batch_ms_median": statistics.median(ms), "batch_ms_p95": pct(ms, 0.95), "batch_ms_max": max(ms),
         "state_rows_max": S["state_rows_max"], "state_rows_last": S["state_rows_last"], "state_memory_bytes_max": S["state_memory_bytes_max"],
         "state_dir_mb": dir_mb(os.path.join(run_dir, "checkpoint", "state")), "checkpoint_dir_mb": dir_mb(os.path.join(run_dir, "checkpoint"))}
    if speed > 0:
        over = [m for m in ms if m > TRIG_MS]
        R.update({"batches_over_trigger": len(over), "batches_over_trigger_pct": round(100 * len(over) / len(ms), 1),
                  "peak_batch_input_events_per_s": round(max(b["numInputRows"] for b in B) / a.trigger_s, 1),
                  "catch_up_after_producer_end_s": round(last / 1000 - P["t_end"], 2),
                  "latency_kafka_to_delta": latency(topic, B),
                  "refresh_wait_derived": {"note": "top-20 refreshes at the end of each event hour; wall wait = remaining event time / speed",
                                           "mean_s": round(1800 / speed, 1), "max_s": round(3600 / speed, 1)}})
        R["sustained"] = R["batch_ms_p95"] <= TRIG_MS and R["catch_up_after_producer_end_s"] <= 2 * a.trigger_s
    R["capacity_vs_real_peak"] = round(R["capacity_events_per_s"] / a.real_peak, 2)
    if a.start_h > 0 or a.hours < 24:
        R["state_note"] = "window run: state starts empty, so state size is not comparable; use the 100x full-day runs for state size"
    json.dump(R, open(os.path.join(RES, f"{name}.json"), "w"), indent=1)
    topics("--delete", "--topic", topic)
    if not a.keep: shutil.rmtree(run_dir, ignore_errors=True)
    print(json.dumps({k: v for k, v in R.items() if not k.startswith("machine") and k != "slice"}), flush=True)


def med(rs, f):
    v = [f(r) for r in rs if f(r) is not None]
    return {"median": statistics.median(v), "min": min(v), "max": max(v), "n": len(v)} if v else None


def summary():
    refresh = [x for f in a.refresh_json for s in json.load(open(f))["per_refresh"] for x in [s["refresh_s"] + s["snapshot_write_s"]]]
    rf = {"files": [os.path.basename(f) for f in a.refresh_json], "refreshes": len(refresh), "median_s": statistics.median(refresh), "p95_s": pct(refresh, 0.95),
          "max_s": max(refresh)} if refresh else None
    cfg = []
    for mod in a.mods:
        for speed in a.speeds:
            rs = [json.load(open(f)) for rep in range(1, a.reps + 1) for f in [os.path.join(RES, f"{name_of(mod, speed, rep)}.json")] if os.path.exists(f)]
            if not rs: continue
            c = {"session_mod_lt": mod, "speed": speed, "reps": len(rs), "events": rs[0]["input_rows"],
                 "runs_with_load_flag": [r["run"] for r in rs if r["load_flag"]],
                 "swap_growth_mb_max": max(r["swap_growth_mb"] for r in rs)}
            for k in ("offered_events_per_s", "processed_events_per_s_wall", "capacity_events_per_s", "capacity_vs_real_peak", "batch_ms_median", "batch_ms_p95",
                      "batches_over_trigger_pct", "peak_batch_input_events_per_s", "catch_up_after_producer_end_s", "state_rows_max", "state_memory_bytes_max", "state_dir_mb"):
                c[k] = med(rs, lambda r: r.get(k))
            if speed > 0:
                for k in ("mean_s", "p50_s", "p95_s", "max_s"): c[f"latency_kafka_to_delta_{k}"] = med(rs, lambda r: r["latency_kafka_to_delta"][k])
                c["sustained_reps"] = sum(r["sustained"] for r in rs)
                if rf and mod == 20:
                    m = c["latency_kafka_to_delta_mean_s"]["median"]
                    c["end_to_end_to_top20_s"] = {"note": "micro-batch latency + wait for the hourly refresh (derived) + refresh and snapshot write",
                                                  "mean": round(m + 1800 / speed + rf["median_s"], 1),
                                                  "worst": round(c["latency_kafka_to_delta_max_s"]["median"] + 3600 / speed + rf["max_s"], 1)}
            cfg.append(c)
    best = {}
    for mod in a.mods:
        ok = [c for c in cfg if c["session_mod_lt"] == mod and c["speed"] > 0 and c["sustained_reps"] == c["reps"]]
        cap = [c["capacity_events_per_s"]["median"] for c in cfg if c["session_mod_lt"] == mod]
        best[str(mod)] = {"highest_sustained_speed": max((c["speed"] for c in ok), default=None),
                          "highest_sustained_offered_events_per_s": max((c["offered_events_per_s"]["median"] for c in ok), default=None),
                          "capacity_events_per_s_best": max(cap, default=None),
                          "capacity_vs_real_peak": round(max(cap) / a.real_peak, 2) if cap else None}
    R = {"tag": a.tag, "start_h": a.start_h, "hours": a.hours, "trigger_s": a.trigger_s, "real_peak_events_per_s": a.real_peak,
         "state_note": "window run: state starts empty; use the 100x full-day runs for state size" if a.start_h > 0 or a.hours < 24 else None,
         "sustained_rule": "p95 batch time <= trigger interval and stream finishes within 2 trigger intervals after the producer",
         "refresh_timing": rf, "configs": cfg, "sustainable": best}
    json.dump(R, open(os.path.join(RES, f"{a.tag}_summary.json"), "w"), indent=1)
    print(json.dumps(R, indent=1))


if __name__ == "__main__":
    plan = [(mod, speed, rep) for mod in a.mods for speed in a.speeds for rep in range(1, a.reps + 1)]
    if a.dry_run:
        tot = 0
        for mod, speed, rep in plan:
            est = a.hours * 3600 / speed + 90 if speed > 0 else None
            tot += est or 0
            print(name_of(mod, speed, rep), "replay + startup ~%d s" % est if est else "capacity run, length depends on throughput")
        print(f"{len(plan)} runs, live replay total ~{tot / 60:.0f} min (capacity runs not included)")
        print(json.dumps(machine(), indent=1))
    elif a.summary_only:
        summary()
    else:
        n = {mod: load_slice(PQ, a.start_h, a.hours, mod)[1]["events"] for mod in a.mods}
        for mod, speed, rep in plan: run_one(mod, speed, rep, n[mod])
        summary()
