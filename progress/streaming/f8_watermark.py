import os, re, sys, json, time, glob, shutil, signal, argparse, subprocess, statistics, datetime
import numpy as np
import polars as pl

ap = argparse.ArgumentParser()
ap.add_argument("step", choices=["start", "cause", "cand", "thr", "summary", "finish"])
ap.add_argument("--name", default="")
ap.add_argument("--max-offsets", type=int, default=10000)
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--cores", type=int, default=8)
ap.add_argument("--partitions", type=int, nargs="+", default=[8, 4])
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--tag", default="best")
ap.add_argument("--max-postpone", type=int, default=3)
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__)); RES = os.path.join(HERE, "results"); PY = sys.executable
WORK = os.path.join(a.root, "f8_work"); os.makedirs(WORK, exist_ok=True)
FLAG = os.path.expanduser("~/data/otto/night_flags/local_timing_active")
BROKER = "localhost:9092"; REF_PQ = os.path.join(a.root, "f7_ref_d1_100x.parquet")
REF_EXPECT = {"pairs_total": 28338032, "distinct_keys": 11347316}
DEC = os.path.join(WORK, "decisions.jsonl"); MIN_FREE_GB = 8.0; SWAP_LIMIT_MB = 1024; RUN_TIMEOUT_S = 1800
now = lambda: datetime.datetime.now().isoformat(timespec="seconds")
wj = lambda n: os.path.join(WORK, n)


def log(m):
    print(f"{now()} {m}", flush=True)


def decide(m):
    open(DEC, "a").write(json.dumps({"time": now(), "decision": m}) + "\n"); log("DECISION " + m)


def sh(c):
    return subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()


def load(n, default=None):
    return json.load(open(wj(n))) if os.path.exists(wj(n)) else default


def save(n, o):
    json.dump(o, open(wj(n), "w"), indent=1)


def jsonl(n):
    return [json.loads(l) for l in open(wj(n))] if os.path.exists(wj(n)) else []


def free_gb():
    return round(int(sh("df -k ~ | tail -1").split()[3]) / 1048576, 2)


def swap_mb():
    return float(re.search(r"used = ([\d.]+)M", sh("sysctl -n vm.swapusage")).group(1))


def power():
    batt = sh("pmset -g batt"); lpm = sh("pmset -g | grep lowpowermode")
    return {"time": now(), "pmset_batt": batt, "lowpowermode": lpm, "on_ac": "AC Power" in batt, "low_power_mode": not re.search(r"lowpowermode\s+0", lpm),
            "ok": "AC Power" in batt and bool(re.search(r"lowpowermode\s+0", lpm))}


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
    return [{"pid": p["pid"], "cpu_pct": p["cpu"], "cmd": p["cmd"][:90]} for p in procs
            if p["cpu"] > 50 and p["pid"] not in mine and not p["cmd"].startswith("ps ") and not re.search("Virtualization.VirtualMachine|com.docker", p["cmd"])]


def topics(*args):
    return subprocess.run(["docker", "exec", "otto-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BROKER, *args], capture_output=True, text=True)


def list_topics():
    r = topics("--list"); assert r.returncode == 0, r.stderr
    return sorted(x for x in r.stdout.split() if x)


def make_topic(parts):
    topic = f"otto_f8_p{parts}_{int(time.time())}"
    assert topic not in load("topics_before.json")["topics"]
    r = topics("--create", "--topic", topic, "--partitions", str(parts), "--replication-factor", "1"); assert r.returncode == 0, r.stderr
    open(wj("created_topics.jsonl"), "a").write(json.dumps({"time": now(), "topic": topic, "partitions": parts}) + "\n")
    pj = wj(f"{topic}_producer.json")
    r = subprocess.run([PY, os.path.join(HERE, "producer.py"), "--topic", topic, "--out", pj, "--speed", "0", "--start-h", "0", "--hours", "24", "--mod", "100"], capture_output=True, text=True, cwd=HERE)
    assert r.returncode == 0, r.stderr[-500:]
    P = json.load(open(pj)); assert P["delivery_errors"] == 0, P
    log(f"topic {topic}: {P['slice']['events']} events preloaded in {P['wall_s']} s")
    return topic, P


def delete_topic(topic):
    assert topic.startswith("otto_f8_") and topic in {t["topic"] for t in jsonl("created_topics.jsonl")}
    r = topics("--delete", "--topic", topic); log(f"delete topic {topic}: rc {r.returncode}")
    open(wj("deleted_topics.jsonl"), "a").write(json.dumps({"time": now(), "topic": topic, "returncode": r.returncode}) + "\n")


def reference():
    ref = pl.read_parquet(REF_PQ); got = {"pairs_total": int(ref["n_ref"].sum()), "distinct_keys": ref.height}
    assert got == REF_EXPECT, f"reference mismatch {got}"
    return ref


def fingerprint(ref, run_dir):
    d = pl.scan_parquet(os.path.join(run_dir, "deltas", "**", "*.parquet")).group_by("aid_a", "aid_b").agg(pl.col("n").sum()).collect()
    j = ref.join(d, on=["aid_a", "aid_b"], how="full", coalesce=True)
    only_ref = j.filter(pl.col("n").is_null()).height; only_run = j.filter(pl.col("n_ref").is_null()).height
    diff = j.filter(pl.col("n").is_not_null() & pl.col("n_ref").is_not_null() & (pl.col("n") != pl.col("n_ref"))).height
    return {"pairs_total": int(d["n"].sum()), "distinct_keys": d.height, "keys_count_differs": diff, "keys_only_in_reference": only_ref, "keys_only_in_run": only_run,
            "equal": only_ref == 0 and only_run == 0 and diff == 0 and int(d["n"].sum()) == int(ref["n_ref"].sum())}


def pct(x, q):
    x = sorted(x)
    return x[min(len(x) - 1, int(q * len(x)))] if x else None


def dir_mb(d):
    return round(sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs) / 1e6, 1)


def run_stream(name, topic, parts, cores, mo, wm, ref):
    base = {"run": name, "topic": topic, "spark_master": f"local[{cores}]", "cores": cores, "kafka_partitions": parts, "shuffle_partitions": 8, "max_offsets_per_trigger": mo, "watermark_delay": wm,
            "mode": "capacity (backlog, availableNow, back-to-back batches)", "slice": "first test day, 100% of sessions (F7 layout)", "driver_mem": "4g"}
    f0 = free_gb()
    if f0 < MIN_FREE_GB:
        decide(f"{name} not started: free disk {f0} GB < {MIN_FREE_GB} GB"); return dict(base, skipped=f"free disk {f0} GB below {MIN_FREE_GB} GB")
    pw = power(); pw_wait = 0
    if not pw["ok"]:
        decide(f"{name}: power state not ok (on_ac={pw['on_ac']}, low_power_mode={pw['low_power_mode']}); waiting 10 min and retrying once")
        time.sleep(600); pw_wait = 600; pw = power()
        if not pw["ok"]:
            decide(f"{name}: power state still not ok after 10 min; timed run skipped"); return dict(base, skipped="power state not ok twice", power_before=pw)
    waited = 0; b = busy(); seen = []
    while b and waited < 60 * a.max_postpone:
        seen += [x for x in b if x["pid"] not in {y["pid"] for y in seen}]
        time.sleep(60); waited += 60; b = busy()
    if seen: decide(f"{name}: postponed {waited} s because of busy processes {[(x['cmd'][-40:], x['cpu_pct']) for x in seen]}; " + ("still busy after 3 postponements, run started and flagged 'started while busy'" if b else "machine idle again"))
    run = f"f8_{name}"; run_dir = os.path.join(a.root, run); sj = wj(f"{name}_stream.json")
    assert not os.path.exists(run_dir), f"{run_dir} exists"
    cmd = [PY, os.path.join(HERE, "stream_job.py"), "--topic", topic, "--run", run, "--out", sj, "--trigger", "available", "--max-offsets", str(mo), "--watermark", wm,
           "--cores", str(cores), "--driver-mem", "4g", "--root", a.root]
    log(f"start {name}: {' '.join(cmd[1:])}")
    s0 = swap_mb(); t = time.time(); slog = open(wj(f"{name}.log"), "w")
    p = subprocess.Popen(cmd, stdout=slog, stderr=slog, cwd=HERE, start_new_session=True)
    peak = {"total_mb": 0}; samples = 0; killed = None; smax = s0
    while p.poll() is None:
        procs = ps(); ids = tree(procs, p.pid); mem = [x for x in procs if x["pid"] in ids]; samples += 1
        tot = sum(x["rss_kb"] for x in mem) / 1024
        if tot > peak["total_mb"]:
            peak = {"total_mb": round(tot), "jvm_mb": round(sum(x["rss_kb"] for x in mem if "java" in x["cmd"].split()[0]) / 1024),
                    "python_mb": round(sum(x["rss_kb"] for x in mem if "java" not in x["cmd"].split()[0]) / 1024), "processes": len(mem), "s_after_start": round(time.time() - t)}
        s = swap_mb(); smax = max(smax, s); f = free_gb()
        if s - s0 > SWAP_LIMIT_MB: killed = f"swap grew {s0} -> {s} MB (> {SWAP_LIMIT_MB} MB)"
        elif f < MIN_FREE_GB: killed = f"free disk {f} GB < {MIN_FREE_GB} GB"
        elif time.time() - t > RUN_TIMEOUT_S: killed = f"run longer than {RUN_TIMEOUT_S} s"
        if killed:
            os.killpg(p.pid, signal.SIGTERM); time.sleep(10)
            try: os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError: pass
            p.wait(); break
        time.sleep(2)
    wall = time.time() - t; pw2 = power()
    common = dict(base, wall_s=round(wall, 1), power_before=pw, power_after=pw2, power_wait_s=pw_wait, busy_postponed_s=waited, busy_processes_seen=seen, busy_at_start=b,
                  started_while_busy=bool(b), swap_used_mb_before=s0, swap_growth_mb_max=round(smax - s0, 1), free_disk_gb_before=f0)
    if killed or p.returncode != 0 or not os.path.exists(sj):
        tail = sh(f"tail -5 '{slog.name}'"); decide(f"{name} failed/stopped: {killed or 'rc ' + str(p.returncode)}; run directory deleted")
        shutil.rmtree(run_dir, ignore_errors=True)
        return dict(common, failed=killed or f"returncode {p.returncode}", log_tail=tail[-600:])
    S = json.load(open(sj)); B = S["batches"]; ms = [x["triggerExecution_ms"] for x in B]
    fp = fingerprint(ref, run_dir)
    R = dict(common, input_rows=S["input_rows"], batches=len(B), rows_dropped_by_watermark=S["rows_dropped_by_watermark"], pairs_total=S["pairs_total"], distinct_keys=S["distinct_keys"],
             reference=REF_EXPECT, fingerprint_vs_reference=fp, equal_to_reference=fp["equal"],
             capacity_events_per_s=round(S["input_rows"] / (sum(ms) / 1000), 1), sum_batch_s=round(sum(ms) / 1000, 1), batch_ms_median=statistics.median(ms), batch_ms_p95=pct(ms, 0.95), batch_ms_max=max(ms),
             state_rows_max=S["state_rows_max"], state_rows_last=S["state_rows_last"], state_rows_removed=S["state_rows_removed"], state_memory_bytes_max=S["state_memory_bytes_max"],
             state_dir_mb=dir_mb(os.path.join(run_dir, "checkpoint", "state")), checkpoint_dir_mb=dir_mb(os.path.join(run_dir, "checkpoint")), deltas_dir_mb=dir_mb(os.path.join(run_dir, "deltas")),
             peak_rss=dict(peak, samples=samples, note="sum of RSS over the stream_job.py process tree, sampled every 2 s with ps; Kafka (Docker) not included"),
             free_disk_gb_after=free_gb())
    shutil.rmtree(run_dir, ignore_errors=True)
    if not pw2["ok"]: decide(f"{name}: power state not ok after the run; run kept and flagged")
    log(f"done {name}: dropped {R['rows_dropped_by_watermark']}, pairs {R['pairs_total']}, keys {R['distinct_keys']}, equal {fp['equal']}, capacity {R['capacity_events_per_s']} ev/s, "
        f"batch median {R['batch_ms_median']} p95 {R['batch_ms_p95']} ms, state rows {R['state_rows_max']}, state mem {R['state_memory_bytes_max']}, peak rss {peak['total_mb']} MB")
    return R


def dump_topic(topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": BROKER, "group.id": f"f8_{time.time()}", "enable.auto.commit": False})
    out = []
    for p in sorted(c.list_topics(topic).topics[topic].partitions):
        hi = c.get_watermark_offsets(TopicPartition(topic, p))[1]
        arr = np.zeros(hi, dtype=np.int64); n = idle = 0
        c.assign([TopicPartition(topic, p, 0)])
        while n < hi and idle < 5:
            ms = c.consume(20000, timeout=5); idle = 0 if ms else idle + 1
            for m in ms: arr[m.offset()] = json.loads(m.value())["ts"]; n += 1
        assert n == hi, f"partition {p}: read {n} of {hi}"
        out.append(arr)
    c.close()
    return out


def wm_s(s):
    m = re.fullmatch(r"(\d+) (second|minute|hour)s?", s); return int(m.group(1)) * {"second": 1, "minute": 60, "hour": 3600}[m.group(2)]


def iso_ms(s):
    return int(round(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000))


def rate_limit(sizes_left, begin, limit):
    total = float(sum(sizes_left))
    out = []
    for b, sz in zip(begin, sizes_left):
        if sz <= 0: out.append(b); continue
        pr = limit * (sz / total); out.append(min(b + sz, b + int(np.ceil(pr) if pr < 1 else np.floor(pr))))
    return out


def emulate_offsets(n, limit):
    cur = [0] * len(n); ends = []
    while any(c < m for c, m in zip(cur, n)):
        cur = rate_limit([m - c for c, m in zip(cur, n)], cur, limit); ends.append(cur)
    return ends


def analyse(ts, ends, wms_ms=None, delay_s=600, shift=0):
    P = len(ts); prev = [0] * P; rows = []; wm = 0; run_max = None; need = 0; model_ok = True; evict = []; before = []
    for i, e in enumerate(ends):
        sl = [ts[p][prev[p]:e[p]] for p in range(P)]
        mn = [int(x.min()) if x.size else None for x in sl]; mx = [int(x.max()) if x.size else None for x in sl]
        if run_max is not None: wm = max(wm, (run_max - delay_s) * 1000)
        if wms_ms is not None and wms_ms[i] != wm: model_ok = False
        evict.append(wms_ms[i] if wms_ms is not None else wm); before.append(run_max)
        used = evict[i - shift] if i >= shift else 0; ref_max = before[i - shift] if i >= shift else None
        d_le = [int((x * 1000 <= used).sum()) for x in sl]; d_lt = [int((x * 1000 < used).sum()) for x in sl]
        bmin = min(v for v in mn if v is not None); bmax = max(v for v in mx if v is not None)
        if ref_max is not None: need = max(need, ref_max - bmin)
        rows.append({"n": int(sum(x.size for x in sl)), "wm_ms": evict[i], "late_wm_ms": used, "min": mn, "max": mx, "bmin": bmin, "bmax": bmax, "d_le": d_le, "d_lt": d_lt, "max_before": ref_max})
        run_max = bmax if run_max is None else max(run_max, bmax); prev = e
    return rows, need, model_ok


def dump_compact(obj, path):
    holes = {}

    def walk(o, k=None):
        if k == "rows":
            h = f"@@{len(holes)}@@"; holes[h] = "[\n" + ",\n".join("  " + json.dumps(r, separators=(",", ":")) for r in o) + "\n ]"; return h
        if isinstance(o, dict): return {kk: walk(v, kk) for kk, v in o.items()}
        if isinstance(o, list): return [walk(x) for x in o]
        return o
    s = json.dumps(walk(obj), indent=1)
    for h, v in holes.items(): s = s.replace(f'"{h}"', v)
    open(path, "w").write(s)


def iso(sec):
    return datetime.datetime.fromtimestamp(sec, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def step_cause():
    ref = reference()
    c = load("cause_topic.json")
    if not c:
        topic, P = make_topic(8); c = {"topic": topic, "producer": P}; save("cause_topic.json", c)
        decide(f"one 8-partition test topic ({topic}) is preloaded once and reused (read from earliest with a new checkpoint each time) by the cause run and all candidate runs, so every candidate reads identical partitions and offsets; throughput repetitions use a new topic per run as in F7")
    topic = c["topic"]; name = "cause_c8_p8_mo10000_wm10min"
    R = load("cause_run.json")
    if not R:
        R = run_stream(name, topic, 8, a.cores, 10000, "10 minutes", ref); save("cause_run.json", R)
    assert "failed" not in R and "skipped" not in R, R
    S = json.load(open(wj(f"{name}_stream.json")))
    npz = wj("topic_p8_ts.npz")
    if not os.path.exists(npz): np.savez(npz, *dump_topic(topic))
    z = np.load(npz); ts = [z[f"arr_{i}"] for i in range(len(z.files))]; P = len(ts); n = [int(x.size) for x in ts]
    B = sorted(S["batches"], key=lambda b: b["batchId"])
    ends = [[b["endOffset"][topic][str(p)] for p in range(P)] for b in B]; wms = [iso_ms(b["watermark"]) for b in B]
    assert ends[-1] == n and sum(n) == S["input_rows"]
    obs = S["rows_dropped_by_watermark"]; tried = {}
    for shift in (0, 1):
        rows, need, model_ok = analyse(ts, ends, wms, 600, shift)
        tot_le = sum(sum(r["d_le"]) for r in rows); tot_lt = sum(sum(r["d_lt"]) for r in rows)
        tried[f"late_filter_uses_watermark_of_batch_N_minus_{shift}"] = {"records_with_ts_le_watermark": tot_le, "records_with_ts_lt_watermark": tot_lt}
        if obs in (tot_le, tot_lt): break
    key = "d_le" if tot_le == obs else "d_lt"
    by_part = [sum(r[key][p] for r in rows) for p in range(P)]
    db = [(B[i]["batchId"], r) for i, r in enumerate(rows) if sum(r[key])]
    spread_end = [max(r["max"]) - min(r["max"]) for r in rows]; spread_start = [max(r["min"]) - min(r["min"]) for r in rows]
    lag = [[(r["max_before"] - r["min"][p]) if r["max_before"] is not None else None for p in range(P)] for r in rows]
    lag0 = 1 + shift; worst = max(range(lag0, len(rows)), key=lambda i: max(lag[i]))
    order_ok = all(bool((np.diff(x) >= 0).all()) for x in ts)
    tbl = [[B[i]["batchId"], r["n"], r["wm_ms"] // 1000, r["late_wm_ms"] // 1000, r["bmin"], r["bmax"], spread_end[i], (r["max_before"] - r["bmin"]) if r["max_before"] is not None else None, sum(r[key]), r[key], r["min"], r["max"]] for i, r in enumerate(rows)]
    emu = emulate_offsets(n, 10000); emu_ok = emu == ends
    sim = []
    if emu_ok:
        for mo in (50000, 20000, 10000, 5000, 2000, 1000):
            e = emulate_offsets(n, mo); need_mo = None
            for dm in (10, 13, 14, 15, 20, 30, 45, 60):
                rr, need_mo, _ = analyse(ts, e, None, dm * 60, shift)
                sim.append({"max_offsets_per_trigger": mo, "watermark_delay_min": dm, "batches": len(e), "predicted_rows_dropped": sum(sum(r[key]) for r in rr)})
            sim.append({"max_offsets_per_trigger": mo, "predicted_min_delay_for_zero_loss_s": need_mo + (1 if key == "d_le" else 0), "largest_lag_s": need_mo})
    p4 = load("p4_sim.json")
    if not p4 and emu_ok:
        t4, _ = make_topic(4)
        try: ts4 = dump_topic(t4)
        finally: delete_topic(t4)
        n4 = [int(x.size) for x in ts4]; e4 = emulate_offsets(n4, 10000); r4, need4, _ = analyse(ts4, e4, None, 600, shift)
        f74 = json.load(open(os.path.join(RES, "f7_cores_c8_p4_cap_r1_stream.json"))); b4 = sorted(f74["batches"], key=lambda b: b["batchId"])
        p4 = {"note": "4-partition topic with the same data, read back and pushed through the same offline model (no stream run here); the F7 runs on 4 partitions measured 0 dropped rows",
              "topic": t4, "records_per_partition": n4, "max_offsets_per_trigger": 10000, "watermark_delay_s": 600, "batches": len(e4), "predicted_rows_dropped": sum(sum(r[key]) for r in r4),
              "largest_lag_s": need4, "predicted_min_delay_for_zero_loss_s": need4 + (1 if key == "d_le" else 0),
              "spread_s_max": max(max(r["max"]) - min(r["max"]) for r in r4), "spread_s_median": statistics.median(max(r["max"]) - min(r["max"]) for r in r4),
              "emulated_offsets_equal_f7_cores_c8_p4_cap_r1": e4 == [[b["endOffset"][f74["topic"]][str(p)] for p in range(4)] for b in b4], "f7_cores_c8_p4_cap_r1_rows_dropped_measured": f74["rows_dropped_by_watermark"]}
        save("p4_sim.json", p4)
    f7 = None; f7p = os.path.join(RES, "f7_cores_c4_p8_cap_r1_stream.json")
    if os.path.exists(f7p):
        S7 = json.load(open(f7p)); B7 = sorted(S7["batches"], key=lambda b: b["batchId"]); t7 = S7["topic"]
        e7 = [[b["endOffset"][t7][str(p)] for p in range(P)] for b in B7]
        if e7[-1] == n:
            r7, _, m7 = analyse(ts, e7, [iso_ms(b["watermark"]) for b in B7], 600, shift); d7 = [sum(r[key][p] for r in r7) for p in range(P)]
            f7 = {"run": "f7_cores_c4_p8_cap_r1 (local[4], 30 Nov)", "partition_sizes_identical_to_tonights_topic": True, "batch_offsets_identical_to_tonights_run": e7 == ends,
                  "watermarks_identical_to_tonights_run": [b["watermark"] for b in B7] == [b["watermark"] for b in B], "rows_dropped_reported": S7["rows_dropped_by_watermark"],
                  "rows_below_watermark_recomputed_from_tonights_topic_dump": sum(d7), "by_partition": d7, "watermark_model_matches": m7}
        else: f7 = {"run": "f7_cores_c4_p8_cap_r1", "partition_sizes_identical_to_tonights_topic": False, "note": "not compared"}
    ev0 = min(int(x[0]) for x in ts)
    C = {"experiment": "F8: cause of the watermark loss on the 8-partition topic (capacity run)", "written": now(),
         "run": {k: v for k, v in R.items() if k not in ("busy_processes_seen",)},
         "method": "stream_job.py unmodified (local[8], 8-partition topic, availableNow, maxOffsetsPerTrigger 10000, watermark 10 minutes). Its per-batch endOffset gives each micro-batch's offset range per partition; "
                   "the topic was read back with a plain Kafka consumer (partition, offset, event ts of every record). Two hypotheses for the late-row filter were tested against the dropped count Spark reports (watermark of the same batch, watermark of the previous batch); the matching one is used below.",
         "topic": {"name": topic, "partitions": P, "records_per_partition": n, "records": sum(n), "event_time_non_decreasing_within_every_partition": order_ok,
                   "first_event": iso(ev0), "last_event": iso(max(int(x[-1]) for x in ts))},
         "check": {"rows_dropped_by_watermark_reported_by_spark": obs, "hypotheses_tried": tried, "late_filter_watermark_lags_batches": shift,
                   "recomputed_equals_reported": tot_le == obs or tot_lt == obs, "matching_comparison": "event time <= late-filter watermark" if tot_le == obs else ("event time < late-filter watermark" if tot_lt == obs else "none"),
                   "late_filter_rule_found": "a record of batch N is dropped when its event time <= the watermark reported for batch N-%d (the watermark reported for batch N itself drives timers/eviction)" % shift,
                   "watermark_model": "watermark of batch N = max(previous watermark, largest event time read in batches < N over ALL partitions - delay)",
                   "watermark_model_reproduces_every_reported_watermark": model_ok,
                   "rate_limiter_emulation_reproduces_every_batch_offset": emu_ok,
                   "rate_limiter_model": "per batch each partition gets floor(maxOffsetsPerTrigger * remaining_in_partition / remaining_total) records (proportional to the remaining backlog, not to event time)"},
         "dropped": {"total": sum(by_part), "by_partition": {str(p): by_part[p] for p in range(P)}, "partitions_with_drops": [p for p in range(P) if by_part[p]],
                     "batches_with_drops": len(db), "batches_total": len(rows), "first_batch_with_drops": db[0][0] if db else None, "last_batch_with_drops": db[-1][0] if db else None,
                     "event_time_range_of_batches_with_drops": [iso(min(r["bmin"] for _, r in db)), iso(max(r["bmax"] for _, r in db))] if db else None,
                     "by_batch": {"columns": ["batchId", "dropped", "dropped_by_partition"], "rows": [[bid, sum(r[key]), r[key]] for bid, r in db]}},
         "event_time_spread": {"definition_spread_s": "within one micro-batch: largest per-partition max event time minus smallest per-partition max event time",
                               "definition_lag_s": "largest event time (any partition) read before the batch whose watermark filters this batch, minus the smallest event time in this batch; a record is dropped when its lag >= watermark delay",
                               "spread_s_median": statistics.median(spread_end), "spread_s_p95": pct(spread_end, 0.95), "spread_s_max": max(spread_end),
                               "spread_of_partition_min_s_max": max(spread_start),
                               "lag_s_median": statistics.median(max(l) for l in lag[lag0:]), "lag_s_max": max(max(l) for l in lag[lag0:]), "watermark_delay_s": 600,
                               "batches_with_lag_ge_delay": sum(1 for l in lag[lag0:] if max(l) >= 600),
                               "worst_batch": {"batchId": B[worst]["batchId"], "watermark": iso(rows[worst]["wm_ms"] // 1000), "late_filter_watermark": iso(rows[worst]["late_wm_ms"] // 1000), "partition_min_event_time": [iso(v) for v in rows[worst]["min"]],
                                               "partition_max_event_time": [iso(v) for v in rows[worst]["max"]], "lag_s_by_partition": lag[worst], "dropped_by_partition": rows[worst][key]},
                               "per_partition_max_lag_s": [max(l[p] for l in lag[lag0:]) for p in range(P)],
                               "min_delay_for_zero_loss_with_these_batches_s": need + (1 if key == "d_le" else 0)},
         "per_batch": {"note": "event times are epoch seconds; watermark_s is the watermark Spark reports for the batch, late_filter_watermark_s the one that decides which rows are dropped", "columns": ["batchId", "numInputRows", "watermark_s", "late_filter_watermark_s", "min_event_ts", "max_event_ts", "spread_s", "lag_s", "dropped", "dropped_by_partition", "min_ts_by_partition", "max_ts_by_partition"], "rows": tbl},
         "simulation_not_stream_runs": {"note": "computed offline from the topic dump with the emulated rate limiter and the watermark model above; these are predictions, the measured values are in f8_watermark_candidates.json",
                                        "valid": emu_ok and model_ok, "rows": sim},
         "f7_run_recheck": f7, "four_partition_comparison_simulated": p4}
    dump_compact(C, os.path.join(RES, "f8_watermark_cause.json"))
    print(json.dumps({"check": C["check"], "dropped": {k: v for k, v in C["dropped"].items() if k != "by_batch"}, "spread": {k: v for k, v in C["event_time_spread"].items() if not k.startswith("def")}, "sim": sim, "f7": f7, "p4": p4}, indent=1))


def write_candidates():
    runs = [load("cause_run.json")] + jsonl("cand_runs.jsonl")
    fam = lambda r: "baseline" if (r["max_offsets_per_trigger"], r["watermark_delay"]) == (10000, "10 minutes") and not r.get("extra_option") else r.get("family")
    tbl = [{"run": r["run"], "family": fam(r), "max_offsets_per_trigger": r["max_offsets_per_trigger"], "watermark_delay": r["watermark_delay"], "status": r.get("failed") or r.get("skipped") or "ok",
            "rows_dropped_by_watermark": r.get("rows_dropped_by_watermark"), "pairs_total": r.get("pairs_total"), "distinct_keys": r.get("distinct_keys"),
            "equal_to_reference": r.get("equal_to_reference"), "capacity_events_per_s": r.get("capacity_events_per_s"), "batches": r.get("batches"), "started_while_busy": r.get("started_while_busy")} for r in runs if r]
    C = {"experiment": "F8: candidates against the watermark loss, 8-partition topic, local[8], capacity (backlog) mode", "written": now(), "reference": REF_EXPECT,
         "equality_method": "same as F7: per-key (aid_a, aid_b) pair counts of the run's deltas joined with ~/data/otto/streaming/f7_ref_d1_100x.parquet; equal = no key missing, no extra key, no count differs, same total",
         "topic": (load("cause_topic.json") or {}).get("topic"), "table": tbl, "notes": load("cand_notes.json", {}), "runs": [r for r in runs if r]}
    json.dump(C, open(os.path.join(RES, "f8_watermark_candidates.json"), "w"), indent=1)
    for t in tbl: print(json.dumps(t))


def step_cand():
    ref = reference(); topic = load("cause_topic.json")["topic"]
    name = a.name or f"cand_c{a.cores}_p8_mo{a.max_offsets}_wm{a.watermark.replace(' ', '')}"
    if any(r["run"] == name for r in jsonl("cand_runs.jsonl")): log(f"skip {name}: exists")
    else:
        R = run_stream(name, topic, 8, a.cores, a.max_offsets, a.watermark, ref)
        R["family"] = "1: smaller maxOffsetsPerTrigger" if a.watermark == "10 minutes" else "2: larger watermark delay"
        open(wj("cand_runs.jsonl"), "a").write(json.dumps(R) + "\n")
    write_candidates()


def write_throughput():
    runs = jsonl("thr_runs.jsonl"); ok = [r for r in runs if "capacity_events_per_s" in r]
    ms = lambda v: {"mean": round(statistics.mean(v), 1), "std": round(statistics.stdev(v), 1) if len(v) > 1 else None, "runs": v, "n": len(v)} if v else None
    rows = []
    for key in sorted({(r["tag"], r["kafka_partitions"], r["watermark_delay"], r["max_offsets_per_trigger"]) for r in ok}, key=lambda k: (k[0] != "best", -k[1])):
        v = [r for r in ok if (r["tag"], r["kafka_partitions"], r["watermark_delay"], r["max_offsets_per_trigger"]) == key]
        rows.append({"set": key[0], "spark_master": v[0]["spark_master"], "kafka_partitions": key[1], "watermark_delay": key[2], "max_offsets_per_trigger": key[3], "shuffle_partitions": 8,
                     "capacity_events_per_s": ms([r["capacity_events_per_s"] for r in v]), "batch_ms_median": ms([r["batch_ms_median"] for r in v]), "batch_ms_p95": ms([r["batch_ms_p95"] for r in v]),
                     "state_rows_max": [r["state_rows_max"] for r in v], "state_memory_bytes_max": [r["state_memory_bytes_max"] for r in v], "state_dir_mb": [r["state_dir_mb"] for r in v],
                     "peak_rss_mb": [r["peak_rss"]["total_mb"] for r in v], "rows_dropped_by_watermark": [r["rows_dropped_by_watermark"] for r in v], "equal_to_reference": [r["equal_to_reference"] for r in v],
                     "pairs_total": [r["pairs_total"] for r in v], "distinct_keys": [r["distinct_keys"] for r in v],
                     "runs_started_while_busy": [r["run"] for r in v if r["started_while_busy"]], "runs_postponed": [r["run"] for r in v if r["busy_postponed_s"]],
                     "power_ok_before_and_after": [r["power_before"]["ok"] and r["power_after"]["ok"] for r in v]})
    T = {"experiment": "F8: throughput with the zero-loss setting, F7 layout (shuffle partitions 8, first test day, 100% sessions, capacity/backlog mode)", "written": now(),
         "throughput_definition": "capacity_events_per_s = input rows / sum of micro-batch triggerExecution times (same as F5/F7)", "reference": REF_EXPECT,
         "table": rows, "missing_or_failed": [{"run": r["run"], "why": r.get("failed") or r.get("skipped")} for r in runs if "capacity_events_per_s" not in r],
         "cost": load("cost.json"), "runs": runs}
    json.dump(T, open(os.path.join(RES, "f8_watermark_throughput.json"), "w"), indent=1)
    for r in rows: print(json.dumps({k: v for k, v in r.items()}))


def step_thr():
    ref = reference()
    for rep in range(1, a.reps + 1):
        for parts in a.partitions:
            name = f"thr_{a.tag}_c{a.cores}_p{parts}_mo{a.max_offsets}_wm{a.watermark.replace(' ', '')}_r{rep}"
            if any(r["run"] == name and "capacity_events_per_s" in r for r in jsonl("thr_runs.jsonl")): log(f"skip {name}: exists"); continue
            topic, P = make_topic(parts)
            try:
                R = run_stream(name, topic, parts, a.cores, a.max_offsets, a.watermark, ref)
            finally:
                delete_topic(topic)
            R.update({"tag": a.tag, "rep": rep, "producer_preload_s": P["wall_s"]})
            open(wj("thr_runs.jsonl"), "a").write(json.dumps(R) + "\n"); write_throughput()
    write_throughput()


def step_summary():
    st = load("start.json"); cause = json.load(open(os.path.join(RES, "f8_watermark_cause.json"))) if os.path.exists(os.path.join(RES, "f8_watermark_cause.json")) else None
    cand = json.load(open(os.path.join(RES, "f8_watermark_candidates.json"))) if os.path.exists(os.path.join(RES, "f8_watermark_candidates.json")) else None
    thr = json.load(open(os.path.join(RES, "f8_watermark_throughput.json"))) if os.path.exists(os.path.join(RES, "f8_watermark_throughput.json")) else None
    fin = load("finish.json"); allr = ([load("cause_run.json")] if load("cause_run.json") else []) + jsonl("cand_runs.jsonl") + jsonl("thr_runs.jsonl")
    S = {"experiment": "F8: watermark loss on the 8-partition topic", "written": now(), "started": st["time"], "elapsed_h": round((time.time() - st["t"]) / 3600, 2),
         "cause": cause and {"check": cause["check"], "dropped": {k: v for k, v in cause["dropped"].items() if k != "by_batch"},
                             "event_time_spread": {k: v for k, v in cause["event_time_spread"].items() if k not in ("worst_batch",)}, "f7_run_recheck": cause["f7_run_recheck"]},
         "candidates": cand and cand["table"], "candidate_notes": cand and cand["notes"], "chosen": load("chosen.json"),
         "throughput": thr and thr["table"], "throughput_missing_or_failed": thr and thr["missing_or_failed"], "cost": thr and thr["cost"],
         "hygiene": {"runs": len(allr), "runs_started_while_busy": [r["run"] for r in allr if r.get("started_while_busy")], "runs_postponed_then_idle": [r["run"] for r in allr if r.get("busy_postponed_s") and not r.get("started_while_busy")],
                     "runs_power_not_ok": [r["run"] for r in allr if not (r.get("power_before", {}).get("ok") and r.get("power_after", {}).get("ok", True))],
                     "runs_failed_or_skipped": [r["run"] for r in allr if "failed" in r or "skipped" in r], "swap_growth_mb_max_over_runs": max((r.get("swap_growth_mb_max", 0) for r in allr), default=None),
                     "power_first": allr[0]["power_before"] if allr else None, "power_last": power()},
         "resources": {"free_disk_gb_start": st["free_disk_gb"], "free_disk_gb_min_seen_before_or_after_runs": min([r[k] for r in allr for k in ("free_disk_gb_before", "free_disk_gb_after") if k in r], default=None),
                       "free_disk_gb_end": (fin or {}).get("free_disk_gb", free_gb()), "min_free_rule_gb": MIN_FREE_GB, "swap_used_mb_start": st["swap_used_mb"], "swap_used_mb_now": swap_mb()},
         "kafka": {"topics_before": load("topics_before.json"), "topics_created": jsonl("created_topics.jsonl"), "topics_deleted": jsonl("deleted_topics.jsonl"), "topics_after": (fin or {}).get("topics_after"),
                   "pre_existing_topics_unchanged": (fin or {}).get("pre_existing_topics_unchanged"), "test_topics_left": (fin or {}).get("test_topics_left"), "otto_kafka_stopped": (fin or {}).get("otto_kafka_stopped")},
         "flag_file": {"path": FLAG, "created": st["time"], "removed": (fin or {}).get("flag_removed"), "exists_now": os.path.exists(FLAG)},
         "files": {"code": ["progress/streaming/f8_watermark.py"] + [os.path.join("progress/streaming", os.path.basename(f)) for f in sorted(glob.glob(os.path.join(HERE, "f8_*.py"))) if not f.endswith("f8_watermark.py")],
                   "results": sorted(os.path.join("progress/streaming/results", os.path.basename(f)) for f in glob.glob(os.path.join(RES, "f8_watermark_*.json"))) + ["progress/streaming/results/f8_watermark_summary.json"],
                   "work_dir_small_logs": WORK},
         "rules_kept": "stream_job.py, producer.py and every other existing file unmodified; settings passed on the command line only; no commit, no push",
         "decisions": [json.loads(l) for l in open(DEC)] if os.path.exists(DEC) else []}
    S["files"]["results"] = sorted(set(S["files"]["results"]))
    json.dump(S, open(os.path.join(RES, "f8_watermark_summary.json"), "w"), indent=1)
    print(json.dumps({k: S[k] for k in ("hygiene", "resources", "kafka", "flag_file")}, indent=1)[:6000])


def step_start():
    if not load("start.json"): save("start.json", {"time": now(), "t": time.time(), "free_disk_gb": free_gb(), "swap_used_mb": swap_mb(), "power": power()})
    if not load("topics_before.json"): save("topics_before.json", {"time": now(), "topics": list_topics()})
    print(json.dumps(load("start.json")), json.dumps(load("topics_before.json")))


def step_finish():
    fin = {"time": now()}
    try:
        before = load("topics_before.json")["topics"]; done = {t["topic"] for t in jsonl("deleted_topics.jsonl") if t["returncode"] == 0}
        for t in jsonl("created_topics.jsonl"):
            if t["topic"] not in done and t["topic"] in list_topics(): delete_topic(t["topic"])
        time.sleep(5); after = list_topics()
        fin.update({"topics_after": after, "pre_existing_topics_unchanged": after == before, "test_topics_left": [t for t in after if t.startswith("otto_f8_")]})
        for f in glob.glob(wj("*.npz")): os.remove(f)
        for d in glob.glob(os.path.join(a.root, "f8_*")):
            if os.path.isdir(d) and d != WORK: shutil.rmtree(d, ignore_errors=True)
    finally:
        r = subprocess.run(["docker", "stop", "otto-kafka"], capture_output=True, text=True)
        fin["otto_kafka_stopped"] = r.returncode == 0 and "otto-kafka" not in sh("docker ps --format '{{.Names}}'").split()
        if os.path.exists(FLAG): os.remove(FLAG)
        fin["flag_removed"] = not os.path.exists(FLAG); fin["free_disk_gb"] = free_gb(); fin["power"] = power()
        save("finish.json", fin); print(json.dumps(fin, indent=1))


if __name__ == "__main__":
    {"start": step_start, "cause": step_cause, "cand": step_cand, "thr": step_thr, "summary": step_summary, "finish": step_finish}[a.step]()
