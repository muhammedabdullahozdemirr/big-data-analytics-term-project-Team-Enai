import glob, gzip, json, os, re, sys, datetime
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp

RAW = sys.argv[1]
OUT = rp("gcp_log_evidence"); os.makedirs(OUT, exist_ok=True)
PROJECT = "big-data-term-project"
Q = {"cpu": 'resource.type="cloud_dataproc_cluster" AND logName:"google.dataproc.startup" AND "CPU platform"',
     "oom": 'resource.type="cloud_dataproc_cluster" AND logName:"google.dataproc.oom-killer"',
     "drv": '(resource.type="cloud_dataproc_cluster" OR resource.type="cloud_dataproc_job") AND resource.labels.cluster_name=("otto-e6ns" OR "otto-e6s") AND ("exited with 143" OR "SIGTERM/SIGKILL" OR "memory pressure") AND NOT logName:"google.dataproc.oom-killer"'}
CMD = "gcloud logging read '<filter>' --project big-data-term-project --freshness=30d --limit <n> --format json"
MASKS = [(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", "<ip>"), (r"[\w.+-]+@[\w-]+\.(?:com|org|net|edu|io)[\w.]*", "<email>"), (r"(?i)(token|secret|password|key)=\S+", r"\1=<masked>"), (r"ya29\.[\w.-]+", "<token>")]


def mask(s):
    n = 0
    for p, r in MASKS: s, k = re.subn(p, r, s); n += k
    return s, n


ep = lambda ts: datetime.datetime.fromisoformat(ts[:19] + "+00:00").timestamp()
msg = lambda e: e.get("jsonPayload", {}).get("message") or e.get("textPayload") or ""
node = lambda e: e.get("labels", {}).get("compute.googleapis.com/resource_name")
runs = []
for f in rglob("*.json"):
    try: d = json.load(open(f))
    except Exception: continue
    if isinstance(d, dict) and "app_id" in d and "t_start_epoch" in d:
        runs.append({"label": d["label"], "app": d["app_id"].replace("application_", ""), "cluster": d["cluster"]["name"], "t0": d["t_start_epoch"], "t1": d["t_end_epoch"], "file": os.path.basename(f)})
fails = json.load(open(rp("e6_single_failures.json")))


def match(e):
    m = msg(e); c = re.search(r"container_(\d+_\d+)_", m); t = ep(e["timestamp"]); cl = e["resource"]["labels"]["cluster_name"]
    if c:
        r = next((r for r in runs if r["app"] == c.group(1)), None)
        if r: return {"run": r["label"], "run_file": r["file"], "matched_by": "YARN container id = app id of the run"}
    f = next((f for f in fails if f["cluster"] == cl and f["t_submit"] <= t <= f["t_fail"]), None)
    if f: return {"run": f["label"], "run_file": "e6_single_failures.json", "matched_by": "cluster name and time between submit and failure of the failed attempt", "attempt": f["attempt"], "setting": f["setting"]}
    r = next((r for r in runs if r["cluster"] == cl and r["t0"] <= t <= r["t1"]), None)
    if r: return {"run": r["label"], "run_file": r["file"], "matched_by": "cluster name and time inside the run window"}
    if cl == "otto-e6s": return {"run": "e6_single_e2std8_x2_r1 (failed attempt, no run JSON)", "run_file": None, "matched_by": "results/overnight_e6.log (local, not in the repo): the only job on otto-e6s after x1_r1 was x2_r1, which failed once with exit 143"}
    return {"run": None, "matched_by": "no run JSON matches this line"}


index = {"project": PROJECT, "read_only": True, "command": CMD, "fetched": datetime.date.today().isoformat(), "masking": "IPv4 addresses, e-mail addresses and token/secret/password/key values are replaced; masked counts are listed per file",
         "files": {}, "lines": []}
raw = {k: sorted(json.load(open(f"{RAW}/{k}.json")), key=lambda e: e["timestamp"]) for k in Q}

seen = set(); out = []; nm = 0
for e in raw["cpu"]:
    m = re.search(r"CPU platform: (.+)$", msg(e)); k = (e["resource"]["labels"]["cluster_uuid"], node(e))
    if not m or k in seen: continue
    seen.add(k); line, n = mask(f'{e["timestamp"]} | {e["resource"]["labels"]["cluster_name"]} | {e["resource"]["labels"]["cluster_uuid"]} | {node(e)} | {e["labels"].get("compute.googleapis.com/zone")} | {msg(e)}'); nm += n
    out.append(line); index["lines"].append({"file": "cpu_platform_lines.txt", "line": len(out), "kind": "cpu_platform", "cluster": e["resource"]["labels"]["cluster_name"], "node": node(e), "cpu_platform": m.group(1).strip(" '\""), "timestamp": e["timestamp"]})
open(f"{OUT}/cpu_platform_lines.txt", "w").write("# timestamp | cluster | cluster uuid | node | zone | message\n" + "\n".join(out) + "\n")
index["files"]["cpu_platform_lines.txt"] = {"filter": Q["cpu"], "entries_returned": len(raw["cpu"]), "lines_kept": len(out), "kept_rule": "first 'CPU platform' line per (cluster uuid, node); each node logs the line more than once", "masked_values": nm}

out = []; nm = 0
for e in raw["oom"]:
    mt = match(e); m = msg(e); line, n = mask(f'{e["timestamp"]} | {e["resource"]["labels"]["cluster_name"]} | {node(e)} | run={mt["run"]} | {m}'); nm += n; out.append(line)
    index["lines"].append(dict({"file": "oom_killer_lines.txt", "line": len(out), "kind": "oom_killer", "cluster": e["resource"]["labels"]["cluster_name"], "node": node(e), "timestamp": e["timestamp"],
                                "killed_process": "Spark driver (SparkSubmit)" if "org.apache.spark.deploy.SparkSubmit" in m else "Spark executor" if "YarnCoarseGrainedExecutorBackend" in m else "other",
                                "xmx": (re.search(r"-Xmx(\S+)", m) or [None, None])[1], "container": (re.search(r"container_\w+", m) or [None])[0]}, **mt))
open(f"{OUT}/oom_killer_lines.txt", "w").write("# timestamp | cluster | node | matched run | message\n" + "\n".join(out) + "\n")
index["files"]["oom_killer_lines.txt"] = {"filter": Q["oom"], "entries_returned": len(raw["oom"]), "lines_kept": len(out), "masked_values": nm}

out = []; nm = 0
for e in raw["oom"] + raw["drv"]:
    m = msg(e)
    if e["resource"]["labels"]["cluster_name"] not in ("otto-e6ns", "otto-e6s") or not ("SparkSubmit" in m or "DriverExitStatus" in m): continue
    mt = match(e); line, n = mask(f'{e["timestamp"]} | {e["logName"].split("/")[-1]} | {e["resource"]["labels"]["cluster_name"]} | {node(e)} | run={mt["run"]} | {m}'.replace("\n", " \\n ")); nm += n; out.append(line)
    index["lines"].append(dict({"file": "driver_kill_lines.txt", "line": len(out), "kind": "driver_killed", "log": e["logName"].split("/")[-1], "cluster": e["resource"]["labels"]["cluster_name"], "node": node(e), "timestamp": e["timestamp"]}, **mt))
out.sort(); open(f"{OUT}/driver_kill_lines.txt", "w").write("# timestamp | log | cluster | node | matched run | message\n" + "\n".join(out) + "\n")
index["files"]["driver_kill_lines.txt"] = {"filter": [Q["oom"] + " (lines whose process is SparkSubmit, single-node clusters)", Q["drv"]], "entries_returned": len(raw["drv"]), "lines_kept": len(out), "masked_values": nm}
json.dump(index, open(f"{OUT}/index.json", "w"), indent=1)
import collections
print({k: v["lines_kept"] for k, v in index["files"].items()}, {k: v["masked_values"] for k, v in index["files"].items()})
print(collections.Counter((l["kind"], l.get("run")) for l in index["lines"] if l["kind"] != "cpu_platform"))
print(collections.Counter((l["cluster"], l["cpu_platform"]) for l in index["lines"] if l["kind"] == "cpu_platform"))
