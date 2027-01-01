import gzip, json, glob, re, sys, collections
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
out = {}
lost = {}
for f in sorted(rglob("e[1-5]*_r?.json")):
    d = json.load(open(f)); cl = d["cluster"]["name"]; lost.setdefault(cl, {})
    for line in open(evpath(d["eventlog"]["path"])):
        if '"SparkListenerExecutorRemoved"' not in line: continue
        e = json.loads(line); m = re.search(r"(container_\d+_\d+_\d+_\d+).*?Exit status: (\d+)", e["Removed Reason"], re.S)
        if m: lost.setdefault(cl, {})[m.group(1)] = {"label": d["label"], "exit": int(m.group(2))}
for cl in sorted(lost):
    oo = lp(f"yarn_logs/{cl}_google.dataproc.oom-killer.json.gz"); nm = lp(f"yarn_logs/{cl}_hadoop-yarn-nodemanager.json.gz")
    if not glob.glob(oo): out[cl] = {"error": "no exported logs"}; continue
    msg = lambda x: x.get("textPayload") or (x.get("jsonPayload") or {}).get("message") or ""
    ooms = [(x["timestamp"], x["resource"]["labels"].get("cluster_name"), (x.get("labels") or {}).get("compute.googleapis.com/resource_name") or (x.get("jsonPayload") or {}).get("hostname", ""), msg(x)) for x in json.load(gzip.open(oo))]
    nml = json.load(gzip.open(nm)); exits = {}; pmem = collections.Counter()
    for x in nml:
        m = msg(x); c = re.search(r"container_\d+_\d+_\d+_\d+", m)
        if c and "Exit code from container" in m: exits[c.group(0)] = (x["timestamp"], int(re.search(r"is : (\d+)", m).group(1)))
        if "beyond" in m and "memory" in m: pmem[c.group(0) if c else "?"] += 1
    rows = {}
    for c, info in lost[cl].items():
        t = exits.get(c, (None, None))[0]
        gaps = [abs((__import__("datetime").datetime.fromisoformat(o[0][:19]) - __import__("datetime").datetime.fromisoformat(t[:19])).total_seconds()) for o in ooms] if t else []
        near = [g for g in gaps if g <= 10]
        rows[c] = {**info, "nm_exit_time": t, "nm_exit_code": exits.get(c, (None, None))[1], "oom_killer_within_10s": len(near), "nearest_oom_killer_gap_s": min(gaps) if gaps else None, "yarn_pmem_limit_kill": pmem.get(c, 0)}
    out[cl] = {"executors_lost": len(rows), "oom_killer_events": len(ooms), "matched_to_oom_killer": sum(1 for r in rows.values() if r["oom_killer_within_10s"]),
               "yarn_memory_limit_kills": sum(pmem.values()), "oom_killer_message": ooms[0][3][:160] if ooms else None, "containers": rows}
json.dump(out, open(rp("executor_death_causes.json"), "w"), indent=1)
for cl, v in out.items(): print(cl, {k: v[k] for k in v if k not in ("containers",)})
