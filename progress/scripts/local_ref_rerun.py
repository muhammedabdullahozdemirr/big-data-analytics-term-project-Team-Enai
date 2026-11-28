import json, os, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); RES = os.path.join(os.path.dirname(HERE), "results", "local"); D = os.path.expanduser("~/data/otto")
sh = lambda c: subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
def tree_rss(root):
    rows = [l.split() for l in subprocess.run(["ps", "-axo", "pid=,ppid=,rss="], capture_output=True, text=True).stdout.splitlines()]
    kids = {}; rss = {}
    for p, pp, r in rows: kids.setdefault(pp, []).append(p); rss[p] = int(r)
    todo, tot = [str(root)], 0
    while todo:
        p = todo.pop(); tot += rss.get(p, 0); todo += kids.get(p, [])
    return tot
def power(): return {"pmset_batt": sh("pmset -g batt"), "lowpowermode": sh("pmset -g | grep -i lowpowermode"), "loadavg": list(os.getloadavg()), "time": time.strftime("%Y-%m-%d %H:%M:%S")}
def wait_idle(limit=3.0, hold=120, max_wait=1800):
    t0 = time.time(); ok_since = None; samples = []
    while True:
        l = os.getloadavg()[0]; samples.append(round(l, 2))
        ok_since = (ok_since or time.time()) if l < limit else None
        if ok_since and time.time() - ok_since >= hold: return {"waited_s": round(time.time() - t0), "reached": True, "load_samples": samples}
        if time.time() - t0 >= max_wait: return {"waited_s": round(time.time() - t0), "reached": False, "load_samples": samples}
        time.sleep(10)
for rep in sys.argv[1:]:
    label = f"lref2_p100_r{rep}"; js = f"{RES}/{label}.json"
    idle = wait_idle(); before = power(); print(label, "idle wait", idle["waited_s"], "s reached", idle["reached"], before["loadavg"], flush=True)
    cmd = [sys.executable, f"{HERE}/covis_job.py", "--data", f"{D}/train.parquet", "--pct", "100", "--shuffle-partitions", "64", "--aqe", "off", "--matrices", "count", "--cache", "parquet",
           "--out", f"{D}/pilot_out/job_out/{label}", "--label", label, "--json", js, "--master", "local[*]", "--driver-memory", "8g",
           "--eventlog", f"file://{D}/pilot_out/job-events", "--cleanup"]
    p = subprocess.Popen(cmd, stdout=open(f"{RES}/{label}.log", "w"), stderr=subprocess.STDOUT); peak = 0; n = 0
    while p.poll() is None:
        peak = max(peak, tree_rss(p.pid)); n += 1; time.sleep(2)
    if p.returncode != 0 or not os.path.exists(js): print(label, "FAILED rc", p.returncode); sys.exit(1)
    r = json.load(open(js)); r["process_tree_rss_peak_gib"] = round(peak / 2**20, 2); r["rss_samples"] = n
    r["idle_wait"] = idle; r["power_before"] = before; r["power_after"] = power(); json.dump(r, open(js, "w"), indent=1)
    print(label, r["timings"], "rss_peak_gib", r["process_tree_rss_peak_gib"], flush=True)
