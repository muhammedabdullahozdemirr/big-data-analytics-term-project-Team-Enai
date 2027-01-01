"""Cluster and job helper of the ranker: up <name> <workers>, job <cluster> <label> <ranker_job.py args...>, down <name>, check.

Uses batch/dataproc (E6 layout: e2-standard-2 master, n2-standard-2 Ice Lake workers, auto-delete flags) and the shared cluster_ledger.json.
"""
import json, os, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE)); DP = f"{ROOT}/batch/dataproc"; RES = f"{ROOT}/results/ranker"; RAW = f"{ROOT}/_local/ranker/raw"
sys.path.insert(0, f"{ROOT}/batch"); from paths import gcp_project, gcp_bucket
PROJECT, REGION, B, BUDGET = gcp_project(), "us-central1", gcp_bucket(), 50.0
ENV = dict(os.environ, PROJECT_ID=PROJECT, CONFIRM="yes", MASTER_DISK="30GB", WORKER_DISK="54GB", MIN_CPU_PLATFORM="Intel Ice Lake", MAX_AGE=os.environ.get("MAX_AGE", "4h"))
PRICE, WT = {"e2-standard-2": 0.06701142, "n2-standard-2": 0.097118}, "n2-standard-2"
LEDGER = f"{ROOT}/results/cluster_ledger.json"
EVENT = f"spark.eventLog.enabled=true,spark.eventLog.dir={B}/eventlogs,spark.eventLog.compress=false,spark.eventLog.rolling.enabled=false"
PROPS = EVENT + ",spark.executor.cores=2,spark.executor.memory=5900m,spark.sql.shuffle.partitions=400"


def sh(cmd, **kw):
    return subprocess.run(cmd, cwd=DP, env=ENV, capture_output=True, text=True, **kw)
def ledger(): return json.load(open(LEDGER))
def save(l): json.dump(l, open(LEDGER, "w"), indent=1)
def rate(n): return PRICE["e2-standard-2"] + n * PRICE[WT] + 0.01 * (2 + 2 * n)
def spent(): return sum(e["usd_per_h"] * ((e.get("deleted") or time.time()) - e["created"]) / 3600 for e in ledger())
def names(kind, name=None):
    cmd = {"clusters": ["gcloud", "dataproc", "clusters", "list", "--project", PROJECT, "--region", REGION, "--format", "value(clusterName)"],
           "vms": ["gcloud", "compute", "instances", "list", "--project", PROJECT, "--format", "value(name)"],
           "disks": ["gcloud", "compute", "disks", "list", "--project", PROJECT, "--format", "value(name)"]}[kind]
    p = sh(cmd); assert p.returncode == 0, p.stderr
    return [x for x in p.stdout.split() if name is None or x == name or x.startswith(name + "-")]


def up(name, n, hours):
    n = int(n); worst = rate(n) * float(hours)
    assert not names("clusters"), "another cluster is running"
    assert spent() + worst <= BUDGET, f"budget: {spent():.2f} + {worst:.2f} > {BUDGET}"
    l = ledger(); l.append({"name": name, "workers": n, "worker_type": WT, "usd_per_h": round(rate(n), 4), "created": time.time(), "deleted": None, "night": "ranker", "worker_disk": ENV["WORKER_DISK"]}); save(l)
    p = sh(["./create_cluster.sh", name, f"w{n}", WT])
    if p.returncode != 0:
        print(p.stdout[-1500:], p.stderr[-1500:]); down(name); sys.exit(1)
    q = sh(["gcloud", "compute", "instances", "list", "--project", PROJECT, "--filter", f"name~^{name}-", "--format", "value(name,cpuPlatform,machineType.basename())"])
    print(q.stdout); print(f"up {name}: {n} workers, {rate(n):.4f} $/h, spent {spent():.2f} $")


def down(name):
    if names("clusters", name):
        sh(["./delete_cluster.sh", name])
    time.sleep(20)
    left = {k: names(k, name) for k in ("clusters", "vms", "disks")}
    l = ledger()
    for e in l:
        if e["name"] == name and not e.get("deleted"):
            e["deleted"] = time.time(); e["verified_deleted"] = not any(left.values()); e["left_vms"] = left["vms"]; e["left_disks"] = left["disks"]
    save(l); print(f"down {name}: left {left}, spent {spent():.2f} $")
    assert not any(left.values())


def job(cluster, label, *args):
    assert sh(["gcloud", "storage", "cp", f"{HERE}/ranker_job.py", f"{B}/code/ranker_job.py", "--quiet"]).returncode == 0
    os.makedirs(RAW, exist_ok=True)
    t = time.time()
    p = sh(["gcloud", "dataproc", "jobs", "submit", "pyspark", f"{B}/code/ranker_job.py", "--project", PROJECT, "--region", REGION, "--cluster", cluster, "--properties", PROPS,
            "--", *args, "--label", label])
    open(f"{RAW}/ranker_{label}.log", "w").write(p.stdout + p.stderr)
    line = [x for x in (p.stdout + p.stderr).splitlines() if x.startswith("RESULT_JSON ")]
    if p.returncode != 0 or not line:
        print(f"job {label} FAILED rc={p.returncode}\n" + (p.stdout + p.stderr)[-3000:]); sys.exit(1)
    r = json.loads(line[-1][len("RESULT_JSON "):])
    e = [x for x in ledger() if x["name"] == cluster][-1]
    r["cluster"] = {"name": cluster, "workers": e["workers"], "worker_type": e["worker_type"], "master_type": "e2-standard-2", "usd_per_h": e["usd_per_h"], "properties": PROPS}
    r["submit_wall_s"] = round(time.time() - t); r["usd_this_job"] = round(r["submit_wall_s"] * e["usd_per_h"] / 3600, 4); r["spent_usd_after"] = round(spent(), 2)
    json.dump(r, open(f"{RES}/ranker_{label}.json", "w"), indent=1)
    print(f"job {label} ok: {r['wall_s']} s in Spark, {r['submit_wall_s']} s submit wall, spent {r['spent_usd_after']} $")


def check():
    print({k: names(k) for k in ("clusters", "vms", "disks")}, f"spent {spent():.2f} $", "open ledger entries", [e["name"] for e in ledger() if not e.get("deleted")])


{"up": up, "down": down, "job": job, "check": check}[sys.argv[1]](*sys.argv[2:])
