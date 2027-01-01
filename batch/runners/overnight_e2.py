import json, os, subprocess, sys, time, datetime
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, HERE); from paths import rp, ROOT, LOCAL, gcp_project, gcp_bucket
DP = f"{HERE}/dataproc"; os.makedirs(LOCAL, exist_ok=True); EDA = f"{ROOT}/results/eda"
PROJECT, REGION = gcp_project(), "us-central1"
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes")
PRICE = {"e2-standard-2": 0.06701142, "e2-standard-4": 0.13402284, "e2-standard-8": 0.26804568, "e2-highmem-2": 0.09039966, "n2-standard-2": 0.097118}
VCPU = {"e2-standard-2": 2, "e2-standard-4": 4, "e2-standard-8": 8, "e2-highmem-2": 2, "n2-standard-2": 2}
BUDGET, MAX_AGE_H = 10.0, 4.0
LEDGER, STATE, LOG = rp("cluster_ledger.json"), f"{LOCAL}/overnight_e2_state.json", f"{LOCAL}/overnight_e2.log"
RUNS = [(25, 1), (100, 1), (25, 2), (100, 2), (25, 3), (100, 3)]
BLOCKS = [("otto-hm4", 4, "e2-highmem-2", "e2_w4_e2hm2"), ("otto-n2x4", 4, "n2-standard-2", "e2_w4_n2std2"),
          ("otto-e4x2", 2, "e2-standard-4", "e2b_w2_e2std4"), ("otto-s8", 0, "e2-standard-8", "e2b_single_e2std8")]
EXPECT = {25: json.load(open(f"{EDA}/pilots/xo_fp_25pct.json"))["polars"], 100: json.load(open(rp("e1_w2_e2std2_p100_r1.json")))["fingerprint"]}

def log(*a):
    s = datetime.datetime.now().strftime("%H:%M:%S ") + " ".join(str(x) for x in a); print(s, flush=True); open(LOG, "a").write(s + "\n")
def sh(cmd, timeout):
    try:
        p = subprocess.run(cmd, cwd=DP, env=ENV, capture_output=True, text=True, timeout=timeout); return p.returncode, (p.stdout + p.stderr)[-1500:]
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
def stop(reason, name=None):
    log("STOP:", reason)
    if name: delete(name)
    state(status="stopped", reason=reason); finish(); sys.exit(1)
def finish():
    rc, out = sh(["./check_clusters.sh"], 300); log("open resources:\n" + out)
    rc, out = sh(["./sweep.sh"], 1800); log("sweep:\n" + out); open(f"{LOCAL}/overnight_sweep.log", "a").write(out + "\n")
    subprocess.run([sys.executable, f"{HERE}/analysis/e2_table.py"], capture_output=True)
def twice(what, fn):
    for attempt in (1, 2):
        rc, out = fn()
        if rc == 0: return True
        log(f"{what} failed (attempt {attempt}) rc={rc}: {out[-600:]}")
        time.sleep(30)
    return False

state(status="running", started=time.time())
for name, n, WT, prefix in BLOCKS:
    runs = RUNS; r = rate(n, WT)
    if spent() + r * MAX_AGE_H > BUDGET: stop(f"budget: spent {spent():.2f} + worst-case block {r * MAX_AGE_H:.2f} > {BUDGET}")
    log(f"=== block {name}: {n} x {WT}, {r:.3f} $/h, spent so far {spent():.2f} $")
    def create():
        if exists(name): sh(["./delete_cluster.sh", name], 1200)
        return sh(["./create_cluster.sh", name, "single" if n == 0 else f"w{n}", WT], 1500)
    t_create = time.time()
    l = ledger(); l.append({"name": name, "workers": n, "worker_type": WT, "usd_per_h": round(r, 4), "created": t_create, "deleted": None}); save_ledger(l)
    if not twice(f"create {name}", create): stop(f"cluster creation failed twice: {name}", name)
    log("created", name, f"in {time.time() - t_create:.0f}s")
    last = {}
    for pct, rep in runs:
        label = f"{prefix}_p{pct}_r{rep}"
        need = last.get(pct, 1800 if pct == 100 else 900) * 1.5
        if (time.time() - t_create) + need > (MAX_AGE_H - 0.25) * 3600: stop(f"not enough cluster lifetime left for {label}", name)
        if spent() > BUDGET: stop("budget exceeded", name)
        state(current=label); t0 = time.time()
        args = ["./submit_job.sh", name, label, "--pct", str(pct), "--shuffle-partitions", "64", "--aqe", "off", "--matrices", "count", "--cache", "parquet"]
        if not twice(f"job {label}", lambda: sh(args, 5400)): stop(f"job failed twice: {label}", name)
        if not twice(f"fetch {label}", lambda: sh(["./fetch_eventlog.sh", label], 900)): stop(f"metric fetch failed twice: {label}", name)
        j = json.load(open(rp(f"{label}.json"))); fp = j["fingerprint"]; ex = EXPECT[pct]
        bad = {k: (fp[k], ex[k]) for k in ("rows", "sum_count", "s1", "s2") if fp[k] != ex[k]}
        if bad: stop(f"fingerprint mismatch in {label}: {bad}", name)
        last[pct] = time.time() - t0
        log(f"ok {label}: total {j['timings']['total_s']}s, session {j['timings']['session_s']}s, exec mem {j['conf']['spark.executor.memory']} cores {j['conf']['spark.executor.cores']}, executors {len([k for k in j['eventlog']['executors']])}, fingerprint ok, spent {spent():.2f} $")
    if not delete(name): stop(f"could not verify deletion of {name}")
state(status="done", current=None); log("ALL BLOCKS DONE, spent", round(spent(), 2)); finish()
