import json, os, subprocess, sys, time, datetime
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, HERE); from paths import rp, ROOT, LOCAL
DP = f"{HERE}/dataproc"; os.makedirs(LOCAL, exist_ok=True); EDA = f"{ROOT}/results/eda"
PROJECT, REGION = "big-data-term-project", "us-central1"
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes")
PRICE = {"e2-standard-2": 0.06701142, "e2-standard-4": 0.13402284, "e2-standard-8": 0.26804568, "e2-highmem-2": 0.09039966, "n2-standard-2": 0.097118}
VCPU = {"e2-standard-2": 2, "e2-standard-4": 4, "e2-standard-8": 8, "e2-highmem-2": 2, "n2-standard-2": 2}
BUDGET, MAX_AGE_H = 15.0, 4.0
LEDGER, STATE, LOG = rp("cluster_ledger.json"), f"{LOCAL}/overnight_n3_state.json", f"{LOCAL}/overnight_n3.log"
B = "gs://big-data-term-project-otto"
BP = {"EXTRA_PROPS": "spark.eventLog.logBlockUpdates.enabled=true"}
def e5b(c, r): return (f"e5b_w4_e2hm2_p100_{c}_r{r}", ["--pct", "100", "--matrices", "all", "--cache", c, "--aqe", "off", "--shuffle-partitions", "64"], 3600, 10800, BP)
REC = ("recall_single_e2std8_lt100", ["--test", f"{B}/data/local_split/test_sessions.parquet", "--labels", f"{B}/data/local_split/test_labels.jsonl", "--recs-py", f"{B}/code/recs.py",
       "--eval-py", f"{B}/code/otto_evaluate.py", "--topk-out", f"{B}/recall/lt100", "--pip", "polars==2.0.0,beartype==0.23.1,tqdm==4.67.1", "--shuffle-partitions", "64", "--aqe", "off"], 3600, 9000,
       {"JOB_FILE": "recall_job.py", "DATA_PATH": f"{B}/data/local_split/train_sessions.parquet"})
E1B = {"EXTRA_PROPS": "spark.executor.cores=2,spark.executor.memory=5900m"}
BLOCKS = [("otto-rec", 0, "e2-standard-8", [REC]),
          ("otto-e5b", 4, "e2-highmem-2", [e5b(c, r) for r, order in ((1, ("parquet", "memory")), (2, ("memory", "parquet")), (3, ("parquet", "memory"))) for c in order]),
          ("otto-e1b", 4, "e2-standard-2", [(f"e1b_w4_e2std2_p100_r{r}", ["--pct", "100", "--matrices", "count", "--cache", "parquet", "--aqe", "off", "--shuffle-partitions", "64"], 1800, 5400, E1B) for r in (1, 2, 3)])]
E5TOPK = json.load(open(rp("e5_w4_e2std2_p100_parquet_r1.json")))["topk"]
EXPECT = {25: json.load(open(f"{EDA}/pilots/xo_fp_25pct.json"))["polars"], 100: json.load(open(rp("e1_w2_e2std2_p100_r1.json")))["fingerprint"]}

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
def stop(reason, name=None):
    log("STOP:", reason)
    if name: delete(name)
    state(status="stopped", reason=reason); finish(); sys.exit(1)
def finish():
    rc, out = sh(["./check_clusters.sh"], 300); log("open resources:\n" + out)
    rc, out = sh(["./sweep.sh"], 1800); log("sweep:\n" + out); open(f"{LOCAL}/overnight_sweep.log", "a").write(out + "\n")
    subprocess.run([sys.executable, f"{HERE}/analysis/e3e5_table.py"], capture_output=True)
def twice(what, fn):
    for attempt in (1, 2):
        rc, out = fn()
        if rc == 0: return True
        log(f"{what} failed (attempt {attempt}) rc={rc}: {out[-600:]}")
        time.sleep(30)
    return False



state(status="running", started=time.time())
def create(name, n, wt):
    r = rate(n, wt)
    if spent() + r * MAX_AGE_H > BUDGET: stop(f"budget: spent {spent():.2f} + worst-case block {r * MAX_AGE_H:.2f} > {BUDGET}")
    log(f"=== cluster {name}: {n} x {wt}, {r:.3f} $/h, spent so far {spent():.2f} $")
    def mk():
        if exists(name): sh(["./delete_cluster.sh", name], 1200)
        return sh(["./create_cluster.sh", name, "single" if n == 0 else f"w{n}", wt], 1500)
    t = time.time(); l = ledger(); l.append({"name": name, "workers": n, "worker_type": wt, "usd_per_h": round(r, 4), "created": t, "deleted": None}); save_ledger(l)
    if not twice(f"create {name}", mk): stop(f"cluster creation failed twice: {name}", name)
    log("created", name, f"in {time.time() - t:.0f}s"); return t
def retire(name):
    rc, out = sh(["./export_yarn_logs.sh", name, "1"], 1200); log(f"yarn log export {name} rc={rc}: {out[-300:]}")
    if not delete(name): stop(f"could not verify deletion of {name}")
for base, n, wt, runs in BLOCKS:
    name, part = base, 0; t_create = create(name, n, wt); seen = {}
    for label, jargs, need0, tmo, env in runs:
        kind = label.rsplit("_r", 1)[0]; need = max([seen.get(kind, 0) * 1.5, max(seen.values(), default=0) * 1.3]) or need0
        if (time.time() - t_create) + need > (MAX_AGE_H - 0.25) * 3600:
            log(f"not enough lifetime left on {name} for {label} (need ~{need:.0f}s): recycling cluster")
            retire(name); part += 1; name = f"{base}{'bcd'[part - 1]}"; t_create = create(name, n, wt)
        if spent() > BUDGET: stop("budget exceeded", name)
        state(current=label); t0 = time.time()
        args = ["./submit_job.sh", name, label] + jargs
        if not twice(f"job {label}", lambda: sh(args, tmo, env)): retire_ok = sh(["./export_yarn_logs.sh", name, "1"], 1200); stop(f"job failed twice: {label}", name)
        if not twice(f"fetch {label}", lambda: sh(["./fetch_eventlog.sh", label], 900)): stop(f"metric fetch failed twice: {label}", name)
        j = json.load(open(rp(f"{label}.json"))); fp = j["fingerprint"]
        if label.startswith("recall"):
            bad = {} if (j["train"]["events"], j["train"]["sessions"]) == (163441169, 10584517) else {"train": j["train"]}
            if j.get("recall_error"): log(f"RECALL PHASE ERROR in {label} (Spark part ok, top-k kept in bucket): {j['recall_error']}")
            elif j["test"]["sessions"] != 1783737: bad["test"] = j["test"]
            extra = "recall " + json.dumps({k: v["recall20"] for k, v in j.get("recall20", {}).items()})
        else:
            ex = EXPECT[100]; bad = {k: (fp[k], ex[k]) for k in ("rows", "sum_count", "s1", "s2") if fp[k] != ex[k]}
            for k, v in j["topk"].items():
                if E5TOPK.get(k, v) != v: bad[f"topk_{k}"] = (v, E5TOPK[k])
            extra = f"exec mem {j['conf']['spark.executor.memory']} cores {j['conf']['spark.executor.cores']}, spill {j['eventlog']['totals']['disk_spill_gb']} GB, cache {j['eventlog'].get('cache')}"
        if bad: stop(f"count mismatch in {label}: {bad}", name)
        seen[kind] = time.time() - t0
        log(f"ok {label}: total {j['timings']['total_s']}s, session {j['timings']['session_s']}s, executors {len(j['eventlog']['executors'])}, {extra}, spent {spent():.2f} $")
    retire(name)
state(status="done", current=None); log("ALL BLOCKS DONE, spent", round(spent(), 2)); finish()
