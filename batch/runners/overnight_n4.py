import json, os, shutil, subprocess, sys, threading, time, datetime, glob
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, HERE); from paths import rp, ROOT, LOCAL
DP = f"{HERE}/dataproc"; os.makedirs(LOCAL, exist_ok=True)
PROJECT, REGION = "big-data-term-project", "us-central1"
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes", SINGLE_DISK="150GB", MASTER_DISK="30GB", WORKER_DISK="55GB", MIN_CPU_PLATFORM="Intel Ice Lake")
PRICE = {"e2-standard-2": 0.06701142, "n2-standard-2": 0.097118, "n2-standard-8": 0.388472, "n2-highmem-8": 0.524096}; VCPU = {"n2-standard-2": 2, "n2-standard-8": 8, "n2-highmem-8": 8}; PLATFORM = "Intel Ice Lake"
BUDGET, MAX_AGE_H, NIGHT_H = 30.0, 4.0, 12.5
LEDGER, STATE, LOG, DEC = rp("cluster_ledger.json"), f"{LOCAL}/overnight_n4_state.json", f"{LOCAL}/overnight_n4.log", f"{LOCAL}/overnight_n4_decisions.json"
PENDING, SSHREC = f"{LOCAL}/overnight_n4_pending_fetch.json", rp("n4_ssh_key_cleanup.json")
FLAG = os.path.expanduser("~/data/otto/night_flags/local_timing_active"); TMP = os.environ.get("N4_TMP", "/private/tmp/claude-501/s/884117364504/scratchpad/n4"); os.makedirs(TMP, exist_ok=True)
B = "gs://big-data-term-project-otto"; DATA = lambda k: f"{B}/data/e6/train_x{k}.parquet"
BASE = json.load(open(rp("e1_w2_e2std2_p100_r1.json"))); FP1, TK1 = BASE["fingerprint"], BASE["topk"]["count"]
JARGS = lambda k: ["--pct", "100", "--matrices", "count", "--cache", "parquet", "--aqe", "off", "--shuffle-partitions", str(64 * k)]
E1B = "spark.executor.cores=2,spark.executor.memory=5900m"
EST = {("w5", 1): 760, ("w5", 4): 1950, ("w3", 1): 980, ("w3", 4): 2900, ("w2", 1): 1260, ("w2", 4): 4100, ("hm", 4): 2400, ("f", 1): 900}
T_NIGHT = time.time()

def run(tag, k, r, props, fault=None, label=None):
    return dict(label=label or f"n4_{tag}_x{k}_r{r}", k=k, args=JARGS(k), env=dict({"EXTRA_PROPS": props} if props else {}, **({"DATA_PATH": DATA(k)} if k > 1 else {})), tmo=3600 if fault else 12600, fault=fault)
BLOCKS = [
    dict(key="f", name="otto-n4f", n=4, wt="n2-standard-2", env={}, runs=[run("fault", 1, 1, E1B, label="n4_fault_base_r1"), run("fault", 1, 1, E1B, "kill", "n4_fault_kill_r1"), run("fault", 1, 1, E1B, "stop", "n4_fault_stop_r1")]),
    dict(key="w5", name="otto-n4w5", n=5, wt="n2-standard-2", env={"WORKER_DISK": "54GB"}, runs=[run("w5_n2std2", k, r, E1B) for k in (1, 4) for r in (1, 2)]),
    dict(key="hm", name="otto-n4h", n=0, wt="n2-highmem-8", env={}, runs=[run("single_n2hm8", 4, r, "HM") for r in (1, 2)]),
    dict(key="w3", name="otto-n4w3", n=3, wt="n2-standard-2", env={}, runs=[run("w3_n2std2", k, r, E1B) for k in (1, 4) for r in (1, 2)]),
    dict(key="w2", name="otto-n4w2", n=2, wt="n2-standard-2", env={}, runs=[run("w2_n2std2", 1, r, E1B) for r in (1, 2)]),
    dict(key="w2", name="otto-n4w2d", n=2, wt="n2-standard-2", env={"WORKER_DISK": "110GB"}, optional_after_first=True, runs=[run("w2_n2std2", 4, r, E1B) for r in (1, 2)]),
]

class BlockStop(Exception): pass
class NightStop(Exception): pass

def log(*a):
    s = datetime.datetime.now().strftime("%H:%M:%S ") + " ".join(str(x) for x in a); print(s, flush=True); open(LOG, "a").write(s + "\n")
def jload(p, default=None): return json.load(open(p)) if os.path.exists(p) else default
def decide(text, **kw):
    d = jload(DEC, []); d.append(dict({"time": datetime.datetime.now().strftime("%F %T"), "decision": text}, **kw)); json.dump(d, open(DEC, "w"), indent=1, ensure_ascii=False); log("DECISION:", text, kw or "")
def sh(cmd, timeout, extra=None, tail=1500):
    try:
        p = subprocess.run(cmd, cwd=DP, env=dict(ENV, **(extra or {})), capture_output=True, text=True, timeout=timeout); return p.returncode, (p.stdout + p.stderr)[-tail:]
    except subprocess.TimeoutExpired: return 124, "timeout"
def shj(cmd, timeout=120):
    try:
        p = subprocess.run(cmd, cwd=DP, env=ENV, capture_output=True, text=True, timeout=timeout); return (json.loads(p.stdout) if p.stdout.strip() else None) if p.returncode == 0 else "ERR"
    except Exception: return "ERR"
def ledger(): return jload(LEDGER, [])
def save_ledger(l): json.dump(l, open(LEDGER, "w"), indent=1)
def rate(n, wt): return PRICE[wt] + 0.01 * VCPU[wt] if n == 0 else PRICE["e2-standard-2"] + n * PRICE[wt] + 0.01 * (2 + n * VCPU[wt])
def spent(now=None):
    now = now or time.time(); return sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in ledger())
def state(**kw):
    s = jload(STATE, {}); s.update(kw, updated=time.time(), spent_usd=round(spent(), 3)); json.dump(s, open(STATE, "w"), indent=1)
def exists(name):
    rc, out = sh(["gcloud", "dataproc", "clusters", "list", "--project", PROJECT, "--region", REGION, "--format", "value(clusterName)"], 120)
    return name in out.split() if rc == 0 else True
def vms(name):
    rc, out = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name)"], 120)
    return [t for t in out.split() if t.startswith(name + "-")] if rc == 0 else ["?"]
def disks(name):
    rc, out = sh(["gcloud", "compute", "disks", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name)"], 120)
    return [t for t in out.split() if t.startswith(name + "-")] if rc == 0 else ["?"]
def delete(name):
    for _ in range(2):
        if not exists(name): break
        sh(["./delete_cluster.sh", name], 1500)
    time.sleep(20); v, d = vms(name), disks(name); gone = not exists(name) and not v and not d
    l = ledger()
    for e in l:
        if e["name"] == name and not e.get("deleted"): e["deleted"] = time.time(); e["verified_deleted"] = gone; e["left_vms"] = v; e["left_disks"] = d
    save_ledger(l); log("delete", name, "verified_gone=", gone, "vms", v, "disks", d); return gone
def sweep():
    rc, out = sh(["./sweep.sh"], 1800, tail=4000); log("sweep:\n" + out); open(f"{LOCAL}/overnight_sweep.log", "a").write(out + "\n"); return out
def twice(what, fn):
    for attempt in (1, 2):
        rc, out = fn()
        if rc == 0: return True
        log(f"{what} failed (attempt {attempt}) rc={rc}: {out[-600:]}"); time.sleep(30)
    return False
CPU = {}
def create(name, n, wt, est_s, env):
    r = rate(n, wt); worst = r * min(MAX_AGE_H, est_s / 3600 + 0.3)
    if spent() + worst > BUDGET: raise NightStop(f"budget: spent {spent():.2f} + estimated block {worst:.2f} > {BUDGET}")
    log(f"=== cluster {name}: {n} x {wt}, {r:.3f} $/h, spent so far {spent():.2f} $, env {env}")
    def mk():
        if exists(name): sh(["./delete_cluster.sh", name], 1500)
        return sh(["./create_cluster.sh", name, "single" if n == 0 else f"w{n}", wt], 1500, env)
    t = time.time(); l = ledger(); l.append({"name": name, "workers": n, "worker_type": wt, "usd_per_h": round(r, 4), "created": t, "deleted": None, "night": "n4", "worker_disk": env.get("WORKER_DISK", ENV["WORKER_DISK"]) if n else ENV["SINGLE_DISK"]}); save_ledger(l)
    if not twice(f"create {name}", mk): delete(name); raise BlockStop(f"cluster creation failed twice: {name}")
    log("created", name, f"in {time.time() - t:.0f}s")
    rc, out = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name,zone.basename(),cpuPlatform,machineType.basename())"], 120)
    CPU[name] = {q[0]: {"zone": q[1], "cpu_platform": q[2], "machine_type": q[3]} for q in (x.split("\t") for x in out.strip().splitlines()) if len(q) == 4}; log("cpu platforms", CPU[name])
    wrong = {q: v for q, v in CPU[name].items() if v["machine_type"] == wt and v["cpu_platform"] != PLATFORM}
    if rc != 0 or not CPU[name] or wrong: delete(name); raise BlockStop(f"cpu platform check failed on {name}: {wrong or out[-300:]}")
    return t
def retire(name):
    rc, out = sh(["./export_yarn_logs.sh", name, "1"], 1200); log(f"yarn log export {name} rc={rc}: {out[-200:]}")
    if not delete(name):
        sweep()
        if exists(name) or vms(name) or disks(name): raise NightStop(f"could not verify deletion of {name}")
        l = ledger()
        for e in l:
            if e["name"] == name: e["verified_deleted"] = True; e["verified_after_sweep"] = True
        save_ledger(l)

def free_gb(): return shutil.disk_usage(os.path.expanduser("~")).free / 1e9
def fetch(label):
    J = rp(f"{label}.json"); j = json.load(open(J)); app, cl = j["app_id"], j["cluster"]["name"]
    if free_gb() < 10: decide(f"free disk {free_gb():.1f} GB < 10 GB: event log of {label} left in the bucket, not downloaded", label=label); return "nodisk"
    os.makedirs(f"{LOCAL}/eventlogs", exist_ok=True); mem = f"{LOCAL}/mem/{label}"; os.makedirs(mem, exist_ok=True)
    env = dict(ENV, CLOUDSDK_STORAGE_CHECK_HASHES="never")
    objs = [o for o in subprocess.run(["gcloud", "storage", "ls", f"{B}/eventlogs/{app}*"], capture_output=True, text=True, env=env).stdout.split() if "inprogress" not in o]
    if not objs: raise RuntimeError(f"no event log object for {app}")
    gz = f"{LOCAL}/eventlogs/{os.path.basename(objs[0])}.gz"
    if subprocess.run(f"set -o pipefail; gcloud storage cat '{objs[0]}' | gzip > '{gz}'", shell=True, executable="/bin/bash", env=env).returncode != 0: raise RuntimeError("event log download failed")
    raw = f"{TMP}/{os.path.basename(objs[0])}"
    try:
        subprocess.run(f"gzip -dc '{gz}' > '{raw}'", shell=True, check=True)
        subprocess.run([sys.executable, f"{HERE}/parse_eventlog.py", raw, J], check=True, capture_output=True)
    finally:
        if os.path.exists(raw): os.remove(raw)
    j = json.load(open(J)); j["eventlog"]["path"] = gz; j["eventlog"]["bucket_object"] = objs[0]; json.dump(j, open(J, "w"), indent=1)
    time.sleep(35)
    for o in subprocess.run(["gcloud", "storage", "ls", f"{B}/mem/{cl}-*.csv"], capture_output=True, text=True, env=env).stdout.split():
        for t in range(4):
            if subprocess.run(f"gcloud storage cat '{o}' > '{mem}/{os.path.basename(o)}.tmp'", shell=True, env=env).returncode == 0: os.replace(f"{mem}/{os.path.basename(o)}.tmp", f"{mem}/{os.path.basename(o)}"); break
            time.sleep(5)
    subprocess.run([sys.executable, f"{HERE}/parse_mem.py", J, mem, f"{cl}-"], check=True, capture_output=True)
    return "ok"
def fetch_or_defer(label):
    if os.path.exists(FLAG):
        p = jload(PENDING, []); p.append(label); json.dump(sorted(set(p)), open(PENDING, "w"), indent=1); log(f"local timing flag present: event log fetch/parse of {label} deferred"); return "deferred"
    for attempt in (1, 2):
        try: return fetch(label)
        except Exception as ex: log(f"fetch {label} failed (attempt {attempt}): {ex!r}"); time.sleep(20)
    p = jload(PENDING, []); p.append(label); json.dump(sorted(set(p)), open(PENDING, "w"), indent=1); decide(f"metric fetch of {label} failed twice; left pending (event log stays in the bucket)", label=label); return "failed"
def drain_pending():
    p = jload(PENDING, [])
    for label in list(p):
        if os.path.exists(FLAG): break
        try:
            if fetch(label) == "ok": p.remove(label); json.dump(p, open(PENDING, "w"), indent=1); log("deferred fetch done:", label)
        except Exception as ex: log(f"deferred fetch {label} failed: {ex!r}")
    return p

def ssh(vm, zone, cmd, tmo):
    return sh(["gcloud", "compute", "ssh", vm, "--zone", zone, "--project", PROJECT, "--tunnel-through-iap", "--quiet", "--strict-host-key-checking=no", "--command", cmd], tmo, tail=6000)
def ssh_keys_state():
    d = shj(["gcloud", "compute", "project-info", "describe", "--project", PROJECT, "--format", "json(commonInstanceMetadata.items)"])
    items = None if d == "ERR" else (((d or {}).get("commonInstanceMetadata") or {}).get("items") or [])
    meta = None if items is None else [i["value"] for i in items if i["key"] in ("ssh-keys", "sshKeys")]
    d2 = shj(["gcloud", "compute", "os-login", "ssh-keys", "list", "--format", "json"])
    osl = None if d2 == "ERR" else [x.get("key") or x.get("value", {}).get("key") for x in (d2 or [])]
    mask = lambda v: [f"{len(x.splitlines())} line(s), {len(x)} chars" for x in v] if v is not None else None
    return {"project_metadata_ssh_keys_entries": None if meta is None else len(meta), "project_metadata_ssh_keys_sizes": mask(meta), "os_login_keys": None if osl is None else len(osl)}, osl
def ssh_key_cleanup():
    rec = jload(SSHREC, {}); before, osl = ssh_keys_state(); steps = []
    if rec.get("at_start", {}).get("project_metadata_ssh_keys_entries") == 0 and before["project_metadata_ssh_keys_entries"]:
        steps.append(("remove project metadata ssh-keys",) + sh(["gcloud", "compute", "project-info", "remove-metadata", "--project", PROJECT, "--keys", "ssh-keys"], 300))
    if rec.get("at_start", {}).get("os_login_keys") == 0 and osl:
        for k in osl: steps.append(("remove os-login key",) + sh(["gcloud", "compute", "os-login", "ssh-keys", "remove", "--key", k, "--quiet"], 120, tail=200))
    after, _ = ssh_keys_state(); rec.setdefault("cleanups", []).append({"time": datetime.datetime.now().strftime("%F %T"), "before": before, "steps": [[s[0], s[1], s[2][-200:]] for s in steps], "after": after})
    json.dump(rec, open(SSHREC, "w"), indent=1); log("ssh key cleanup:", before, "->", after)

POLL = r'''for i in $(seq 1 420); do A=$(curl -s -m 3 localhost:4040/api/v1/applications | python3 -c "import json,sys;print(json.load(sys.stdin)[0]['id'])" 2>/dev/null); if [ -n "$A" ]; then S=$(curl -s -m 3 localhost:4040/api/v1/applications/$A/stages/2 | python3 -c "import json,sys;d=[x for x in json.load(sys.stdin) if x['status']=='ACTIVE'][0];print(d['status'],d['numCompleteTasks'],d['numTasks'])" 2>/dev/null); set -- $S; if [ "$1" = ACTIVE ] && [ "${2:-0}" -ge 12 ]; then echo "READY $(date +%s) $A $S"; exit 0; fi; fi; sleep 2; done; echo NOTREADY; exit 3'''
FSCK = "hdfs fsck / 2>/dev/null | tail -22; echo ---; hdfs dfsadmin -report 2>/dev/null | grep -iE 'Live datanodes|Dead datanodes|Missing blocks|Under replicated|corrupt'; echo ---; echo dfs.replication=$(hdfs getconf -confKey dfs.replication 2>/dev/null); yarn node -list -all 2>/dev/null | tail -8"
def inject(kind, name, label, t_submit, base_session_s, rec):
    try:
        zone = CPU[name][f"{name}-m"]["zone"]; target = f"{name}-w-1"; rec.update(kind=kind, target=target, t_submit=t_submit)
        t_at = t_submit + 140; rec["timing_method"] = "fixed time: 140 s after job submit; in the base run of this cluster the pair stage ran from about 87 s to 233 s after submit (driver start 11 s + session 28 s + first job 2 s + session stage 45 s, pair stage 146 s). The Spark REST poll used in the first attempt found no UI on port 4040 and is not used"
        if time.time() < t_at: time.sleep(t_at - time.time())
        rec["t_inject_start"] = time.time()
        if kind == "kill":
            rc, out = ssh(target, zone, "echo before=$(pgrep -fc '[C]oarseGrainedExecutorBackend'); echo local_dir_bytes=$(sudo du -sb /hadoop/yarn/nm-local-dir/usercache 2>/dev/null | cut -f1); echo t=$(date +%s.%N); sudo pkill -9 -f '[C]oarseGrainedExecutorBackend'; echo pkill_rc=$?; sleep 1; echo after=$(pgrep -fc '[C]oarseGrainedExecutorBackend')", 180)
        else:
            rc, out = sh(["gcloud", "compute", "instances", "stop", target, "--zone", zone, "--project", PROJECT, "--quiet"], 600)
        rec["t_inject_end"] = time.time(); rec["inject_rc"] = rc; rec["inject_output"] = out[-600:]; log(f"inject {kind} on {target}: rc={rc} {out[-300:]}")
        time.sleep(90); rc, out = ssh(f"{name}-m", zone, FSCK, 300); rec["hdfs_during_job"] = {"t": time.time(), "rc": rc, "output": out[-3500:]}
    except Exception as ex: rec["error"] = repr(ex); log("inject error", repr(ex))

def check(j, k):
    fp, tk = j["fingerprint"], j["topk"]["count"]
    bad = {q: (fp[q], k * FP1[q]) for q in ("rows", "sum_count") if fp[q] != k * FP1[q]}
    bad.update({f"topk_{q}": (tk[q], k * TK1[q]) for q in ("rows", "items") if tk[q] != k * TK1[q]})
    if k == 1: bad.update({q: (fp[q], FP1[q]) for q in ("s1", "s2", "h") if fp[q] != FP1[q]}); bad.update({} if tk == TK1 else {"topk": tk})
    return bad
def hm_props(name):
    d = shj(["gcloud", "dataproc", "clusters", "describe", name, "--project", PROJECT, "--region", REGION, "--format", "json(config.softwareConfig.properties)"])
    pr = {} if d in ("ERR", None) else d["config"]["softwareConfig"]["properties"]
    nm, mx = pr.get("yarn:yarn.nodemanager.resource.memory-mb"), pr.get("yarn:yarn.scheduler.maximum-allocation-mb")
    lim = min(int(nm) / 2 if nm else 1e9, int(mx) if mx else 1e9); mem = 20000 if lim == 1e9 else min(20000, int(lim / 1.1) - 64)
    props = f"spark.executor.cores=4,spark.executor.memory={mem}m,spark.executor.instances=2,spark.driver.memory=8192m"
    decide(f"n2-highmem-8 setting: {props}", yarn_nodemanager_memory_mb=nm, yarn_max_allocation_mb=mx, rule="E6 tuned logic: 2 executors x 4 cores; executor memory = min(20000m, what fits twice in YARN with 10% overhead); driver 8192m, outside YARN")
    return props

def block(b):
    name, n, wt, runs, key = b["name"], b["n"], b["wt"], b["runs"], b["key"]; seen = {}; made = False
    need = lambda x: seen[x["k"]] * 1.15 if x["k"] in seen else EST[(key, x["k"])]
    todo = []
    for x in runs:
        j = jload(rp(f"{x['label']}.json"))
        if j and "fingerprint" in j and not check(j, x["k"]) and not x["fault"]: log("already done, skipping:", x["label"])
        elif x["fault"] and os.path.exists(rp(f"{x['label']}_injection.json")): log("already done, skipping:", x["label"])
        else: todo.append(x)
    if not todo: return
    try:
        if os.environ.get("N4_REUSE") == name and exists(name):
            t_create = [e for e in ledger() if e["name"] == name and not e.get("deleted")][0]["created"]; made = True; log("reusing running cluster", name)
            rc, out = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name,zone.basename(),cpuPlatform,machineType.basename())"], 120)
            CPU[name] = {q[0]: {"zone": q[1], "cpu_platform": q[2], "machine_type": q[3]} for q in (y.split("\t") for y in out.strip().splitlines()) if len(q) == 4}
        else:
            t_create = create(name, n, wt, sum(need(x) for x in todo), b["env"]); made = True
        props_hm = hm_props(name) if key == "hm" else None
        if key == "f":
            zone = CPU[name][f"{name}-m"]["zone"]; rc, out = ssh(f"{name}-m", zone, "echo ssh_ok; " + FSCK, 300); log("ssh test rc", rc, out[-400:])
            if rc != 0 or "ssh_ok" not in out:
                time.sleep(30); rc, out = ssh(f"{name}-m", zone, "echo ssh_ok; " + FSCK, 300)
            if rc != 0 or "ssh_ok" not in out: raise BlockStop(f"ssh through IAP does not work on {name}: {out[-400:]}")
            json.dump({"hdfs_before": {"t": time.time(), "output": out[-3500:]}}, open(rp("n4_fault_hdfs_before.json"), "w"), indent=1)
        for i, x in enumerate(todo):
            label, k = x["label"], x["k"]
            if time.time() + need(x) > T_NIGHT + NIGHT_H * 3600: decide(f"night time limit ({NIGHT_H} h): {label} and the rest of {name} not started"); break
            if spent() + rate(n, wt) * need(x) / 3600 > BUDGET: raise NightStop(f"budget: {label} would pass {BUDGET} (spent {spent():.2f})")
            if (time.time() - t_create) + need(x) > (MAX_AGE_H - 0.25) * 3600:
                if b.get("optional_after_first") and i > 0: decide(f"not enough cluster lifetime for {label}: staying with {i} repetition(s) on {name}"); break
                log(f"not enough lifetime left on {name} for {label}: recycling cluster"); retire(name); made = False; name = name + "b"; t_create = create(name, n, wt, sum(need(y) for y in todo[i:]), b["env"]); made = True
            env = dict(x["env"]);
            if env.get("EXTRA_PROPS") == "HM": env["EXTRA_PROPS"] = props_hm
            state(current=label, cluster=name); t0 = time.time(); rec = {}; th = None
            if x["fault"]:
                bj = jload(rp("n4_fault_base_r1.json")) or jload(rp("e6_w4_n2std2_x1_r1.json"))
                if x["fault"] == "stop": time.sleep(60)
                t0 = time.time(); th = threading.Thread(target=inject, args=(x["fault"], name, label, t0, bj["timings"]["session_s"], rec)); th.start()
                rc, out = sh(["./submit_job.sh", name, label] + x["args"], x["tmo"], env); ok = rc == 0
                th.join(1500); rec.update(job_rc=rc, job_finished=ok, job_wall_s=round(time.time() - t0, 1), job_output_tail=None if ok else out[-1200:])
                zone = CPU[name][f"{name}-m"]["zone"]; rc2, out2 = ssh(f"{name}-m", zone, FSCK, 300); rec["hdfs_after_job"] = {"t": time.time(), "rc": rc2, "output": out2[-3500:]}
                rc3, out3 = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name,status)"], 120); rec["vm_status_after_job"] = out3.strip()
                json.dump(rec, open(rp(f"{label}_injection.json"), "w"), indent=1)
                if not ok: decide(f"{label}: job did not finish after the injection (rc={rc}); recorded as a result, not retried", label=label); fetch_or_defer(label) if os.path.exists(rp(f"{label}.json")) else None; continue
            else:
                ok = twice(f"job {label}", lambda: sh(["./submit_job.sh", name, label] + x["args"], x["tmo"], env))
                if not ok: raise BlockStop(f"job failed twice: {label}")
            j = json.load(open(rp(f"{label}.json"))); j["cpu_platforms"] = CPU[name]; j["night"] = "n4"; json.dump(j, open(rp(f"{label}.json"), "w"), indent=1)
            bad = check(j, k)
            if bad: raise BlockStop(f"fingerprint mismatch in {label}: {bad}")
            seen[k] = time.time() - t0; fs = fetch_or_defer(label); j = json.load(open(rp(f"{label}.json"))); e = j.get("eventlog", {})
            log(f"ok {label}: compute {j['timings']['total_s'] - j['timings']['session_s']:.0f}s, total {j['timings']['total_s']}s, fingerprint ok, fetch {fs}, "
                + (f"executors {len(e['executors'])} (removed {sum(1 for v in e['executors'].values() if 'removed_epoch' in v)}), shuffle {e['totals']['shuffle_write_gb']} GB, spill {e['totals']['disk_spill_gb']} GB, " if "totals" in e else "")
                + f"spent {spent():.2f} $")
    except BlockStop as ex:
        decide(f"block {b['name']} stopped: {ex}", block=b["name"])
    finally:
        if made:
            try: retire(name)
            finally:
                if key == "f": ssh_key_cleanup()

if __name__ == "__main__":
    only = [a for a in sys.argv[1:] if not a.startswith("-")]
    if not os.path.exists(SSHREC): json.dump({"at_start": ssh_keys_state()[0]}, open(SSHREC, "w"), indent=1)
    state(status="running", started=time.time()); log(f"night start, spent {spent():.2f} $, free disk {free_gb():.1f} GB, flag {os.path.exists(FLAG)}")
    try:
        for b in BLOCKS:
            if only and b["name"] not in only: continue
            block(b); drain_pending()
        state(status="runs_done", current=None)
    except NightStop as ex:
        decide(f"night stopped: {ex}"); state(status="stopped", reason=str(ex))
    except Exception as ex:
        decide(f"runner error: {ex!r}"); state(status="error", reason=repr(ex))
    finally:
        out = sweep(); ssh_key_cleanup(); rc, chk = sh(["./check_clusters.sh"], 300, tail=3000); log("open resources:\n" + chk)
        t_wait = time.time()
        while jload(PENDING, []) and time.time() - t_wait < 4 * 3600:
            if not os.path.exists(FLAG): drain_pending()
            if jload(PENDING, []): time.sleep(300)
        log("END, spent", round(spent(), 2), "pending fetch:", jload(PENDING, [])); state(finished=time.time(), pending=jload(PENDING, []))
