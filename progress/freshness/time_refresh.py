import argparse, json, os, platform, re, statistics, subprocess, time
import polars as pl
from snapgen import KEY, STEP, T0, TMP, _in, iter_snapshots, n_snapshots
from snapshots import rank_top

ap = argparse.ArgumentParser()
ap.add_argument("--split", required=True)
ap.add_argument("--base", required=True)
ap.add_argument("--base-stats", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--interval", type=int, default=3600)
ap.add_argument("--pct", type=int, default=20)
ap.add_argument("--passes", type=int, default=3, help="incremental passes over the whole week")
ap.add_argument("--full-at", type=int, nargs="*", help="snapshot indexes k where the full rebuild is timed (default: first, middle, last)")
ap.add_argument("--full-repeats", type=int, default=3)
a = ap.parse_args()

n_snap = n_snapshots(a.interval)
full_at = a.full_at or sorted({1, n_snap // 2, n_snap - 1})
tmp = f"{TMP}/deltas_timing_{os.getpid()}"
base = pl.scan_parquet(a.base)


def power():
    run = lambda *c: subprocess.run(c, capture_output=True, text=True).stdout
    src = re.search(r"drawing from '([^']+)'", run("pmset", "-g", "batt"))
    lpm = re.search(r"lowpowermode\s+(\d)", run("pmset", "-g"))
    return {"source": src.group(1) if src else None, "low_power_mode": bool(int(lpm.group(1))) if lpm else None}


def canon(top):
    return top.sort(["aid_a", "rank"])


def full_rebuild(cum, hi):
    tops = []
    for lo in range(0, hi, STEP):
        c = base.filter(_in(lo)).collect().with_columns(pl.col("count").cast(pl.Int64))
        d = cum.get(lo // STEP)
        if d is not None:
            c = pl.concat([c, d]).group_by(KEY).agg(pl.col("count").sum())
        tops.append(rank_top(c))
    return pl.concat(tops)


def cumulative(k):
    d = (pl.scan_parquet([f"{tmp}/k{i}.parquet" for i in range(1, k + 1) if os.path.exists(f"{tmp}/k{i}.parquet")])
           .group_by(KEY).agg(pl.col("n").sum().cast(pl.Int64).alias("count")).collect())
    hi = max(base.select(pl.col("aid_a").max()).collect().item(), d["aid_a"].max()) + 1
    return {s: x for (s,), x in d.with_columns((pl.col("aid_a") // STEP).alias("s")).partition_by("s", as_dict=True, include_key=False).items()}, hi


R = {"what": "time to refresh the top-20 lists when a snapshot interval of new pairs arrives",
     "incremental": "re-rank only items with new pairs in the interval; time between two snapshots of snapgen.iter_snapshots (reads the interval's pairs, updates cumulative counts, re-ranks)",
     "full": "re-rank every item from base counts on disk plus cumulative test-week counts held in memory",
     "prepare": "first snapshot: staging test-week pairs, reading the base counts once, initial top-20; not part of either refresh time",
     "interval_s": a.interval, "matrix_sample": f"session % 100 < {a.pct}", "base": os.path.basename(a.base), "n_snapshots": n_snap,
     "machine": platform.platform(), "cpu_count": os.cpu_count(), "polars": pl.__version__, "polars_threads": pl.thread_pool_size(),
     "loadavg_start": os.getloadavg(), "power_start": power(), "passes": a.passes, "full_repeats": a.full_repeats}

steps, prepare, full = {}, [], {}
for p in range(a.passes):
    gen = iter_snapshots(a.split, a.base, a.base_stats, a.interval, a.pct, tmp=tmp)
    t = time.perf_counter(); next(gen); prepare.append(time.perf_counter() - t)
    for k in range(1, n_snap):
        t = time.perf_counter(); s = next(gen); dt = time.perf_counter() - t
        st = steps.setdefault(k, {"k": k, "t_k": s["t_k"], "touched_items": s["touched_items"], "new_raw_pairs": s["new_raw_pairs"], "t_s": []})
        st["t_s"].append(dt)
        if p == 0 and k in full_at:
            cum, hi = cumulative(k)
            ts = []
            for _ in range(a.full_repeats):
                t = time.perf_counter(); ft = full_rebuild(cum, hi); ts.append(time.perf_counter() - t)
            full[k] = {"k": k, "t_k": s["t_k"], "rows": ft.height, "t_s": [round(x, 3) for x in ts], "t_median_s": round(statistics.median(ts), 3),
                       "identical_to_incremental": canon(ft).equals(canon(s["top"]))}
            del cum, ft
            print("full", full[k], flush=True)
    gen.close()
    print(f"pass {p + 1}/{a.passes} done", flush=True)

per_step = []
for k in sorted(steps):
    st = steps[k]
    per_step.append({**{x: st[x] for x in ("k", "t_k", "touched_items", "new_raw_pairs")}, "t_median_s": round(statistics.median(st["t_s"]), 4), "t_s": [round(x, 4) for x in st["t_s"]]})
med = sorted(x["t_median_s"] for x in per_step)
R["loadavg_end"] = os.getloadavg()
R["power_end"] = power()
R["prepare_s"] = [round(x, 2) for x in prepare]
R["incremental_summary"] = {"steps": len(med), "median_s": statistics.median(med), "p95_s": med[int(0.95 * (len(med) - 1))], "max_s": med[-1],
                            "sum_s": round(sum(med), 2), "median_touched_items": statistics.median(x["touched_items"] for x in per_step)}
R["full_rebuild"] = [full[k] for k in sorted(full)]
R["incremental_per_step"] = per_step
json.dump(R, open(a.out, "w"), indent=1)
print(json.dumps({k: v for k, v in R.items() if k != "incremental_per_step"}, indent=1))
