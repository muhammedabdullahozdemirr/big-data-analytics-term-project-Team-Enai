import json, os, subprocess, sys, time, datetime
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, HERE); from paths import rp, ROOT, LOCAL
DP = f"{HERE}/dataproc"; os.makedirs(LOCAL, exist_ok=True)
PROJECT, REGION = "big-data-term-project", "us-central1"
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes", SINGLE_DISK="150GB", MASTER_DISK="30GB", WORKER_DISK="55GB", MIN_CPU_PLATFORM="Intel Ice Lake")
PRICE = {"e2-standard-2": 0.06701142, "n2-standard-2": 0.097118, "n2-standard-8": 0.388472}; VCPU = {"e2-standard-2": 2, "n2-standard-2": 2, "n2-standard-8": 8}; PLATFORM = "Intel Ice Lake"
BUDGET, MAX_AGE_H = 20.0, 4.0
LEDGER, STATE, LOG = rp("cluster_ledger.json"), f"{LOCAL}/overnight_e6_state.json", f"{LOCAL}/overnight_e6.log"
B = "gs://big-data-term-project-otto"; DATA = lambda k: f"{B}/data/e6/train_x{k}.parquet"
BASE = json.load(open(rp("e1_w2_e2std2_p100_r1.json"))); FP1, TK1 = BASE["fingerprint"], BASE["topk"]["count"]
EVENTS1, SESSIONS1 = 216716096, 12899779
JARGS = lambda k: ["--pct", "100", "--matrices", "count", "--cache", "parquet", "--aqe", "off", "--shuffle-partitions", str(64 * k)]
E1B = "spark.executor.cores=2,spark.executor.memory=5900m"
NEED0 = {"gen": 1200, 1: 1500, 2: 2400, 4: 4500}
def gen(k): return dict(label=f"e6gen_x{k}", k=k, kind="gen", args=["--scale", str(k), "--dest", DATA(k)], env={"JOB_FILE": "e6_gen.py"}, tmo=5400)
def run(tag, k, r, props): return dict(label=f"e6_{tag}_x{k}_r{r}", k=k, kind=k, args=JARGS(k), env=dict({"EXTRA_PROPS": props} if props else {}, **({"DATA_PATH": DATA(k)} if k > 1 else {})), tmo=12600)
TUNED = "spark.executor.cores=4,spark.executor.memory=9600m,spark.executor.instances=2,spark.driver.memory=4096m"
BLOCKS = [("otto-e6nw", 4, "n2-standard-2", [run("w4_n2std2", 1, 1, E1B)] + [run("w4_n2std2", k, r, E1B) for k in (2, 4) for r in (1, 2, 3)]),
          ("otto-e6ns", 0, "n2-standard-8", [run("single_n2std8", 1, 1, None)] + [run("single_n2std8", k, r, None) for k in (2, 4) for r in (1, 2, 3)])]

def log(*a):
    s = datetime.datetime.now().strftime("%H:%M:%S ") + " ".join(str(x) for x in a); print(s, flush=True); open(LOG, "a").write(s + "\n")
def sh(cmd, timeout, extra=None):
    try:
        p = subprocess.run(cmd, cwd=DP, env=dict(ENV, **(extra or {})), capture_output=True, text=True, timeout=timeout); return p.returncode, (p.stdout + p.stderr)[-1500:]
    except subprocess.TimeoutExpired: return 124, "timeout"
def ledger(): return json.load(open(LEDGER)) if os.path.exists(LEDGER) else []
def save_ledger(l): json.dump(l, open(LEDGER, "w"), indent=1)
def rate(n, wt): return PRICE[wt] + 0.01 * VCPU[wt] if n == 0 else PRICE["e2-standard-2"] + n * PRICE[wt] + 0.01 * (2 + n * VCPU[wt])
def spent(now=None):
    now = now or time.time(); return sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in ledger())
def state(**kw):
    s = json.load(open(STATE)) if os.path.exists(STATE) else {}; s.update(kw, updated=time.time(), spent_usd=round(spent(), 3)); json.dump(s, open(STATE, "w"), indent=1)
def exists(name):
    rc, out = sh(["gcloud", "dataproc", "clusters", "list", "--project", PROJECT, "--region", REGION, "--format", "value(clusterName)"], 120)
    return name in out.split()
def vms(name):
    rc, out = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name)"], 120)
    return [t for t in out.split() if t.startswith(name + "-")] if rc == 0 else ["?"]
def delete(name):
    for _ in range(2):
        if not exists(name): break
        sh(["./delete_cluster.sh", name], 1200)
    gone = not exists(name) and not vms(name)
    l = ledger()
    for e in l:
        if e["name"] == name and not e.get("deleted"): e["deleted"] = time.time(); e["verified_deleted"] = gone
    save_ledger(l); log("delete", name, "verified_gone=", gone); return gone
def finish():
    rc, out = sh(["./check_clusters.sh"], 300); log("open resources:\n" + out)
    rc, out = sh(["./sweep.sh"], 1800); log("sweep:\n" + out); open(f"{LOCAL}/overnight_sweep.log", "a").write(out + "\n")
def stop(reason, name=None):
    log("STOP:", reason)
    if name:
        rc, out = sh(["./export_yarn_logs.sh", name, "1"], 1200); log(f"yarn log export {name} rc={rc}")
        delete(name)
    state(status="stopped", reason=reason); finish(); sys.exit(1)
def twice(what, fn):
    for attempt in (1, 2):
        rc, out = fn()
        if rc == 0: return True
        log(f"{what} failed (attempt {attempt}) rc={rc}: {out[-600:]}")
        time.sleep(30)
    return False
def create(name, n, wt, est_s):
    r = rate(n, wt); worst = r * min(MAX_AGE_H, est_s / 3600 + 0.3)
    if spent() + worst > BUDGET: stop(f"budget: spent {spent():.2f} + estimated block {worst:.2f} > {BUDGET}")
    log(f"=== cluster {name}: {n} x {wt}, {r:.3f} $/h, spent so far {spent():.2f} $")
    def mk():
        if exists(name): sh(["./delete_cluster.sh", name], 1200)
        return sh(["./create_cluster.sh", name, "single" if n == 0 else f"w{n}", wt], 1500)
    t = time.time(); l = ledger(); l.append({"name": name, "workers": n, "worker_type": wt, "usd_per_h": round(r, 4), "created": t, "deleted": None}); save_ledger(l)
    if not twice(f"create {name}", mk): stop(f"cluster creation failed twice: {name}", name)
    log("created", name, f"in {time.time() - t:.0f}s")
    rc, out = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name,zone.basename(),cpuPlatform,machineType.basename())"], 120)
    CPU[name] = {q[0]: {"zone": q[1], "cpu_platform": q[2], "machine_type": q[3]} for q in (l.split("\t") for l in out.strip().splitlines()) if len(q) == 4}; log("cpu platforms", CPU[name])
    wrong = {q: v for q, v in CPU[name].items() if v["machine_type"] == wt and v["cpu_platform"] != PLATFORM}
    if rc != 0 or not CPU[name] or wrong: stop(f"cpu platform check failed on {name}: {wrong or out[-300:]}", name)
    return t
CPU = {}
def retire(name):
    rc, out = sh(["./export_yarn_logs.sh", name, "1"], 1200); log(f"yarn log export {name} rc={rc}: {out[-200:]}")
    if not delete(name): stop(f"could not verify deletion of {name}")


TUNE_NOTE = {"props": TUNED, "reason": "default single-node setting asks for 2 x (12633m + 10% overhead) executors + 8192m driver = about 36 GB on a 31.35 GiB node, and the Dataproc oom-killer killed the driver; tuned: 2 executors x 4 cores x 9600m (+10% overhead) + 4096m driver = about 25.2 GB, so about 20% of node memory stays free for the OS and daemons",
             "counterpart": "cluster E1b setting (explicit executor size instead of the Dataproc default)"}
OLD = "python3 -u runners/overnight_e6[.]py"
def old_alive(): return subprocess.run(["pgrep", "-f", OLD], capture_output=True).returncode == 0
def oom_events(name, t0):
    ts = datetime.datetime.utcfromtimestamp(t0 - 30).strftime("%Y-%m-%dT%H:%M:%SZ")
    rc, out = 1, ""
    try:
        p = subprocess.run(["gcloud", "logging", "read", f'resource.type="cloud_dataproc_cluster" AND resource.labels.cluster_name="{name}" AND logName:"google.dataproc.oom-killer" AND timestamp>="{ts}"',
                            "--project", PROJECT, "--format", "json", "--limit", "200"], capture_output=True, text=True, timeout=300); rc, out = p.returncode, p.stdout
    except subprocess.TimeoutExpired: pass
    try: ev = json.loads(out) if rc == 0 else None
    except Exception: ev = None
    if ev is None: return None
    return [{"timestamp": x.get("timestamp"), "message": str((x.get("jsonPayload") or {}).get("message") or x.get("textPayload") or "")[:400]} for x in ev]

if "--takeover" in sys.argv:
    import re
    log("single-node runner waiting for the cluster block of overnight_e6.py")
    while True:
        txt = open(LOG).read(); tail = txt[txt.rfind("=== cluster otto-e6nw"):]
        if "ok e6_w4_n2std2_x4_r3" in tail and re.search(r"delete otto-e6nw\w* verified_gone= True", tail[tail.index("ok e6_w4_n2std2_x4_r3"):]): break
        if "STOP:" in tail or not old_alive(): log("single-node runner: cluster block did not finish cleanly, not starting"); sys.exit(1)
        time.sleep(0.5)
    subprocess.run(["pkill", "-f", OLD]); time.sleep(1); subprocess.run(["pkill", "-f", "create_cluster.sh otto-e6ns"]); log("old runner stopped after the cluster block; single-node block continues with overnight_e6_single.py")
    time.sleep(45)
    for _ in range(20):
        if not exists("otto-e6ns") and not vms("otto-e6ns"): break
        sh(["./delete_cluster.sh", "otto-e6ns"], 1200); time.sleep(30)
    else: stop("leftover otto-e6ns from the old runner could not be removed")
    l = ledger()
    for e in l:
        if e["name"] == "otto-e6ns" and not e.get("deleted"): e["deleted"] = time.time(); e["verified_deleted"] = True; e["note"] = "opened by the old runner at takeover"
    save_ledger(l)

state(status="running", runner="overnight_e6_single.py")
base, n, wt = "otto-e6ns", 0, "n2-standard-8"; tag = "single_n2std8"
mk = lambda k, r, tuned: dict(run(tag + ("_tuned" if tuned else ""), k, r, TUNED if tuned else None), tuned=tuned)
queue = [mk(1, 1, False)] + [mk(k, r, False) for k in (2, 4) for r in (1, 2, 3)]
seen, disk, tuned_on, default_deaths = {}, {}, False, []
if "--tuned2x" in sys.argv: queue, tuned_on = [mk(2, r, True) for r in (1, 2, 3)], True
def need(x):
    if x["kind"] in seen: return seen[x["kind"]] * 1.5
    if x["kind"] == 4 and 2 in seen: return max(NEED0[4], seen[2] * 3)
    return NEED0[x["kind"]]
name, part = base, 0; t_create = create(name, n, wt, sum(NEED0[x["kind"]] for x in queue))
while queue:
    x = queue.pop(0); label, k = x["label"], x["k"]
    if k == 4 and 4 not in disk and 2 in disk:
        start, peak, total = disk[2]; pred = start + 2.2 * (peak - start)
        log(f"disk gate for 4x on {base}: 2x used {start:.1f} -> {peak:.1f} of {total:.1f} GiB, predicted 4x peak {pred:.1f}")
        if pred > 0.92 * total: stop(f"4x would not fit on disk ({pred:.1f} of {total:.1f} GiB predicted)", name)
    if (time.time() - t_create) + need(x) > (MAX_AGE_H - 0.25) * 3600:
        log(f"not enough lifetime left on {name} for {label} (need ~{need(x):.0f}s): recycling cluster")
        retire(name); part += 1; name = f"{base}{'bcd'[part - 1]}"; t_create = create(name, n, wt, sum(need(y) for y in [x] + queue))
    if spent() + rate(n, wt) * need(x) / 3600 > BUDGET: stop(f"budget: {label} would pass {BUDGET}", name)
    state(current=label); ok, switched = False, False
    for attempt in (1, 2):
        t0 = time.time(); rc, out = sh(["./submit_job.sh", name, label] + x["args"], x["tmo"], x["env"])
        if rc == 0: ok = True; break
        log(f"job {label} failed (attempt {attempt}) rc={rc}: {out[-600:]}"); time.sleep(90)
        ev = oom_events(name, t0); log(f"oom-killer events on {name} since submit: {None if ev is None else len(ev)}", (ev or [])[:2])
        rec = {"label": label, "cluster": name, "setting": "tuned" if x["tuned"] else "default", "props": TUNED if x["tuned"] else "Dataproc default", "attempt": attempt, "t_submit": t0, "t_fail": time.time(), "rc": rc,
               "output_tail": out[-1500:], "exit_143_in_output": "143" in out, "oom_killer_events": ev, "cpu_platforms": CPU[name]}
        f = rp("e6_single_failures.json"); a = json.load(open(f)) if os.path.exists(f) else []; a.append(rec); json.dump(a, open(f, "w"), indent=1)
        if not x["tuned"] and k > 1 and ev:
            default_deaths.append(label); switched = True; break
    if switched:
        rest = [y for y in queue if not y["tuned"]]
        log(f"default setting died on {label} with oom-killer events: switching to tuned setting ({TUNED}); skipped default runs: {[y['label'] for y in rest]}")
        new = ([] if tuned_on else [mk(1, 1, True)]) + [mk(k, x_r, True) for x_r in (1, 2, 3)] + [mk(y["k"], int(y["label"].rsplit("_r", 1)[1]), True) for y in rest if y["k"] != k]
        queue = new; tuned_on = True; state(tuned=TUNE_NOTE, default_deaths=default_deaths); continue
    if not ok: stop(f"job failed twice: {label}" + (" (tuned setting)" if x["tuned"] else ""), name)
    if not twice(f"fetch {label}", lambda: sh(["./fetch_eventlog.sh", label], 900)): stop(f"metric fetch failed twice: {label}", name)
    j = json.load(open(rp(f"{label}.json"))); fp, tk = j["fingerprint"], j["topk"]["count"]
    j["cpu_platforms"] = CPU[name]; j["memory_setting"] = dict(TUNE_NOTE, name="tuned", default_died_on=default_deaths) if x["tuned"] else {"name": "default", "props": "Dataproc default"}
    json.dump(j, open(rp(f"{label}.json"), "w"), indent=1)
    bad = {q: (fp[q], k * FP1[q]) for q in ("rows", "sum_count") if fp[q] != k * FP1[q]}
    bad.update({f"topk_{q}": (tk[q], k * TK1[q]) for q in ("rows", "items") if tk[q] != k * TK1[q]})
    if k == 1: bad.update({q: (fp[q], FP1[q]) for q in ("s1", "s2", "h") if fp[q] != FP1[q]}); bad.update({} if tk == TK1 else {"topk": tk})
    if bad: stop(f"count mismatch in {label}: {bad}", name)
    seen[x["kind"]] = time.time() - t0
    wk = list(j.get("node_usage", {}).values())
    if wk:
        d = (max(v["disk_used_start_gib"] for v in wk), max(v["disk_used_peak_gib"] for v in wk), wk[0]["disk_total_gib"])
        disk[k] = (d[0], max(d[1], disk.get(k, (0, 0, 0))[1]), d[2])
    e = j["eventlog"]; lost = sum(1 for v in e["executors"].values() if "removed_epoch" in v)
    log(f"ok {label}: compute {j['timings']['total_s'] - j['timings']['session_s']:.0f}s, total {j['timings']['total_s']}s, exec {j['conf']['spark.executor.memory']} x {j['conf']['spark.executor.cores']} core, driver {j['conf'].get('spark.driver.memory')}, "
        f"executors {len(e['executors'])} (removed {lost}), shuffle {e['totals']['shuffle_write_gb']} GB, spill {e['totals']['disk_spill_gb']} GB, "
        f"node mem peak {max(v['mem_used_peak_gib'] for v in wk) if wk else None}, disk {disk.get(k)}, spent {spent():.2f} $")
retire(name)
state(status="done", current=None); log("ALL BLOCKS DONE, spent", round(spent(), 2)); finish()
