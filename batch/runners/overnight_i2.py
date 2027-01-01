import json, os, subprocess, sys, time, datetime
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, HERE); from paths import rp, ROOT, LOCAL
DP = f"{HERE}/dataproc"; os.makedirs(LOCAL, exist_ok=True)
PROJECT, REGION = "big-data-term-project", "us-central1"
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes", SINGLE_DISK="150GB", MASTER_DISK="30GB", WORKER_DISK="55GB", MIN_CPU_PLATFORM="Intel Ice Lake")
PRICE = {"e2-standard-2": 0.06701142, "n2-standard-2": 0.097118, "n2-standard-8": 0.388472}; VCPU = {"e2-standard-2": 2, "n2-standard-2": 2, "n2-standard-8": 8}; PLATFORM = "Intel Ice Lake"
BUDGET, MAX_AGE_H = 20.0, 4.0
LEDGER, STATE, LOG = rp("cluster_ledger.json"), f"{LOCAL}/overnight_i2_state.json", f"{LOCAL}/overnight_i2.log"
B = "gs://big-data-term-project-otto"; DATA = lambda k: f"{B}/data/e6/train_x{k}.parquet"
BASE = json.load(open(rp("e1_w2_e2std2_p100_r1.json"))); FP1, TK1 = BASE["fingerprint"], BASE["topk"]["count"]
EVENTS1, SESSIONS1 = 216716096, 12899779
JARGS = lambda k: ["--pct", "100", "--matrices", "count", "--cache", "parquet", "--aqe", "off", "--shuffle-partitions", str(64 * k)]
E1B = "spark.executor.cores=2,spark.executor.memory=5900m"
NEED0 = {"gen": 1200, 1: 1500, 2: 2400, 4: 4500}
def gen(k): return dict(label=f"e6gen_x{k}", k=k, kind="gen", args=["--scale", str(k), "--dest", DATA(k)], env={"JOB_FILE": "e6_gen.py"}, tmo=5400)
def run(tag, k, r, props): return dict(label=f"e6_{tag}_x{k}_r{r}", k=k, kind=k, args=JARGS(k), env=dict({"EXTRA_PROPS": props} if props else {}, **({"DATA_PATH": DATA(k)} if k > 1 else {})), tmo=12600)
def prun(k, pk, r): return dict(label=f"i2_w4_n2std2_x{k}_pack{pk}_r{r}", k=k, kind=k, args=JARGS(k) + ["--pack-key", pk], env=dict({"EXTRA_PROPS": E1B}, **({"DATA_PATH": DATA(k)} if k > 1 else {})), tmo=12600)
BLOCKS = [("otto-i2w", 4, "n2-standard-2", [prun(1, pk, r) for r in (1, 2, 3) for pk in ("off", "on")] + [prun(4, pk, 1) for pk in ("off", "on")])]
if "--extra4x" in sys.argv: BLOCKS = [("otto-i2w", 4, "n2-standard-2", [prun(4, pk, r) for r in (2, 3) for pk in ("off", "on")])]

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

state(status="running", started=time.time())
for base, n, wt, runs in BLOCKS:
    seen = {}; disk = {}
    def need(x):
        if x["kind"] in seen: return seen[x["kind"]] * 1.5
        if x["kind"] == 4 and 2 in seen: return max(NEED0[4], seen[2] * 3)
        return NEED0[x["kind"]]
    name, part = base, 0; t_create = create(name, n, wt, sum(NEED0[x["kind"]] for x in runs))
    for i, x in enumerate(runs):
        label, k = x["label"], x["k"]
        if x["kind"] == 4 and 4 not in disk and 2 in disk:
            start, peak, total = disk[2]; pred = start + 2.2 * (peak - start)
            log(f"disk gate for 4x on {base}: 2x used {start:.1f} -> {peak:.1f} of {total:.1f} GiB, predicted 4x peak {pred:.1f}")
            if pred > 0.92 * total: stop(f"4x would not fit on disk ({pred:.1f} of {total:.1f} GiB predicted)", name)
        if (time.time() - t_create) + need(x) > (MAX_AGE_H - 0.25) * 3600:
            log(f"not enough lifetime left on {name} for {label} (need ~{need(x):.0f}s): recycling cluster")
            retire(name); part += 1; name = f"{base}{'bcd'[part - 1]}"; t_create = create(name, n, wt, sum(need(y) for y in runs[i:]))
        if spent() + rate(n, wt) * need(x) / 3600 > BUDGET: stop(f"budget: {label} would pass {BUDGET}", name)
        state(current=label); t0 = time.time()
        if not twice(f"job {label}", lambda: sh(["./submit_job.sh", name, label] + x["args"], x["tmo"], x["env"])): stop(f"job failed twice: {label}", name)
        j = json.load(open(rp(f"{label}.json")))
        if x["kind"] == "gen":
            s = j["stats"]
            if (s["events"], s["sessions"]) != (k * EVENTS1, k * SESSIONS1): stop(f"generated data mismatch in {label}: {s}", name)
            seen["gen"] = time.time() - t0; log(f"ok {label}: {s}, files {j['files']}, {j['timings']['total_s']}s, spent {spent():.2f} $"); continue
        if not twice(f"fetch {label}", lambda: sh(["./fetch_eventlog.sh", label], 900)): stop(f"metric fetch failed twice: {label}", name)
        j = json.load(open(rp(f"{label}.json"))); fp, tk = j["fingerprint"], j["topk"]["count"]
        j["cpu_platforms"] = CPU[name]; json.dump(j, open(rp(f"{label}.json"), "w"), indent=1)
        bad = {q: (fp[q], k * FP1[q]) for q in ("rows", "sum_count") if fp[q] != k * FP1[q]}
        bad.update({f"topk_{q}": (tk[q], k * TK1[q]) for q in ("rows", "items") if tk[q] != k * TK1[q]})
        if k == 1: bad.update({q: (fp[q], FP1[q]) for q in ("s1", "s2", "h") if fp[q] != FP1[q]}); bad.update({} if tk == TK1 else {"topk": tk})
        if bad: stop(f"count mismatch in {label}: {bad}", name)
        seen[x["kind"]] = time.time() - t0
        wk = [v for q, v in j.get("node_usage", {}).items() if "-w-" in q] or list(j.get("node_usage", {}).values())
        if wk:
            d = (max(v["disk_used_start_gib"] for v in wk), max(v["disk_used_peak_gib"] for v in wk), wk[0]["disk_total_gib"])
            disk[k] = (d[0], max(d[1], disk.get(k, (0, 0, 0))[1]), d[2])
        e = j["eventlog"]; lost = sum(1 for v in e["executors"].values() if "removed_epoch" in v)
        log(f"ok {label}: compute {j['timings']['total_s'] - j['timings']['session_s']:.0f}s, total {j['timings']['total_s']}s, exec {j['conf']['spark.executor.memory']} x {j['conf']['spark.executor.cores']} core, "
            f"executors {len(e['executors'])} (removed {lost}), shuffle {e['totals']['shuffle_write_gb']} GB, spill {e['totals']['disk_spill_gb']} GB, "
            f"node mem peak {max(v['mem_used_peak_gib'] for v in wk) if wk else None}, disk {disk.get(k)}, spent {spent():.2f} $")
    retire(name)
state(status="done", current=None); log("ALL BLOCKS DONE, spent", round(spent(), 2)); finish()
