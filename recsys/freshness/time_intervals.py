import argparse, json, os, platform, re, statistics, subprocess, time
import polars as pl
from snapgen import TMP, iter_snapshots, n_snapshots

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base", required=True)
ap.add_argument("--base-stats", required=True)
ap.add_argument("--out-dir", required=True, help="writes interval_time_<variant>_<pct>pct.json per variant")
ap.add_argument("--variants", nargs="+", default=["static:0", "daily:86400", "hourly:3600", "15min:900"], help="name:interval_s; interval 0 is the static matrix")
ap.add_argument("--pct", type=int, default=100)
ap.add_argument("--passes", type=int, default=1)
ap.add_argument("--power-wait-s", type=int, default=600)
ap.add_argument("--busy-wait-s", type=int, default=60)
a = ap.parse_args()

run = lambda *c: subprocess.run(c, capture_output=True, text=True).stdout
IGNORE = re.compile("docker|kafka|com.apple.Virtualization", re.I)


def power():
    src = re.search(r"drawing from '([^']+)'", run("pmset", "-g", "batt"))
    lpm = re.search(r"lowpowermode\s+(\d)", run("pmset", "-g"))
    return {"source": src.group(1) if src else None, "low_power_mode": bool(int(lpm.group(1))) if lpm else None}


def busy():
    out = []
    for line in run("ps", "-Ao", "pid=,pcpu=,comm=").splitlines():
        p = line.split(None, 2)
        if len(p) == 3 and int(p[0]) != os.getpid() and float(p[1]) > 50 and not IGNORE.search(p[2]) and not p[2].endswith("/ps"):
            out.append({"pid": int(p[0]), "cpu_pct": float(p[1]), "cmd": p[2][-60:]})
    return out


def gate():
    """Measurement rules: AC power and low power mode off (wait once, else skip); unrelated busy processes defer the start up to 3 times."""
    g = {"power": power(), "decisions": []}
    if g["power"] != {"source": "AC Power", "low_power_mode": False}:
        g["decisions"].append(f"not on AC or low power mode on: waited {a.power_wait_s} s and checked again")
        time.sleep(a.power_wait_s)
        g["power"] = power()
        if g["power"] != {"source": "AC Power", "low_power_mode": False}:
            g["decisions"].append("still not on AC with low power mode off: timing skipped")
            return g, False
    for i in range(3):
        b = busy()
        if not b:
            break
        g["decisions"].append({"deferred_s": a.busy_wait_s, "busy": b})
        time.sleep(a.busy_wait_s)
    g["busy_at_start"] = busy()
    g["started_while_busy"] = bool(g["busy_at_start"])
    if g["started_while_busy"]:
        g["decisions"].append("3 deferrals used: started while busy")
    g["loadavg_start"] = os.getloadavg()
    return g, True


for v in a.variants:
    name, interval = v.split(":"); interval = int(interval)
    n_snap = n_snapshots(interval)
    R = {"what": "compute time of one update policy for the count matrix: initial build plus one incremental top-20 refresh per snapshot",
         "variant": name, "interval_s": interval, "n_snapshots": n_snap, "updates": n_snap - 1, "matrix_sample": f"session % 100 < {a.pct}", "base": os.path.basename(a.base),
         "prepare": "first snapshot: reads the base counts and ranks the initial top-20; for non-static policies it also stages the test-week pairs per snapshot",
         "incremental": "time between two snapshots of snapgen.iter_snapshots: reads the interval's pairs, updates cumulative counts, re-ranks only items with new pairs",
         "machine": platform.platform(), "cpu_count": os.cpu_count(), "polars": pl.__version__, "polars_threads": pl.thread_pool_size(), "passes": a.passes}
    R["measurement"], ok = gate()
    out = f"{a.out_dir}/interval_time_{name}_{a.pct}pct.json"
    if not ok:
        R["skipped"] = True
        json.dump(R, open(out, "w"), indent=1); print(name, "skipped", flush=True)
        continue
    steps, prepare = {}, []
    for p in range(a.passes):
        gen = iter_snapshots(a.split, a.base, a.base_stats, interval or 86400, a.pct, n_snap=n_snap, tmp=f"{TMP}/deltas_timing_{os.getpid()}")
        t = time.perf_counter(); next(gen); prepare.append(time.perf_counter() - t)
        for k in range(1, n_snap):
            t = time.perf_counter(); s = next(gen); dt = time.perf_counter() - t
            steps.setdefault(k, {"k": k, "t_k": s["t_k"], "touched_items": s["touched_items"], "new_raw_pairs": s["new_raw_pairs"], "t_s": []})["t_s"].append(dt)
        gen.close()
        print(f"{name} pass {p + 1}/{a.passes} done", flush=True)
    per_step = [{**{x: st[x] for x in ("k", "t_k", "touched_items", "new_raw_pairs")}, "t_median_s": round(statistics.median(st["t_s"]), 4), "t_s": [round(x, 4) for x in st["t_s"]]}
                for st in (steps[k] for k in sorted(steps))]
    med = sorted(x["t_median_s"] for x in per_step)
    R["measurement"]["loadavg_end"] = os.getloadavg()
    R["measurement"]["power_end"] = power()
    R["prepare_s"] = [round(x, 2) for x in prepare]
    R["prepare_median_s"] = round(statistics.median(prepare), 2)
    R["incremental_summary"] = {"steps": len(med), "median_s": statistics.median(med), "p95_s": med[int(0.95 * (len(med) - 1))], "max_s": med[-1], "sum_s": round(sum(med), 2),
                                "median_touched_items": statistics.median(x["touched_items"] for x in per_step)} if med else {"steps": 0, "sum_s": 0.0}
    R["total_compute_s"] = round(R["prepare_median_s"] + R["incremental_summary"]["sum_s"], 2)
    R["incremental_per_step"] = per_step
    json.dump(R, open(out, "w"), indent=1)
    print(json.dumps({k: x for k, x in R.items() if k != "incremental_per_step"}, indent=1), flush=True)
