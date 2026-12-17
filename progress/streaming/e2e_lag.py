import os, re, sys, json, glob, time, shutil, signal, argparse, platform, subprocess, datetime
import numpy as np
import polars as pl
from slices import load_slice, PQ
from refresh_top20 import top_k, add, norm, canon, lists, SCHEMA, KEY

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "results")
FRESH = os.path.join(HERE, "..", "freshness")
BROKER = "localhost:9092"
TOP_SCHEMA = {**SCHEMA, "rank": pl.Int8}
CUM_SCHEMA = {"aid_a": pl.Int32, "aid_b": pl.Int32, "n": pl.Int64, "base": pl.Int64}
IGNORE = re.compile("docker|kafka|com.apple.Virtualization", re.I)


def sh(*c):
    return subprocess.run(c, capture_output=True, text=True).stdout


def topics(*args):
    return subprocess.run(["docker", "exec", "otto-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BROKER, *args], capture_output=True, text=True)


def topic_list():
    return sorted(t for t in topics("--list").stdout.split() if t)


def power():
    src = re.search(r"drawing from '([^']+)'", sh("pmset", "-g", "batt"))
    lpm = re.search(r"lowpowermode\s+(\d)", sh("pmset", "-g"))
    return {"source": src.group(1) if src else None, "low_power_mode": bool(int(lpm.group(1))) if lpm else None}


def swap_mb():
    return float(re.search(r"used = ([\d.]+)M", sh("sysctl", "-n", "vm.swapusage")).group(1))


def busy(own=()):
    out = []
    for line in sh("ps", "-Ao", "pid=,pcpu=,comm=").splitlines():
        p = line.split(None, 2)
        if len(p) == 3 and int(p[0]) not in (os.getpid(), *own) and float(p[1]) > 50 and not IGNORE.search(p[2]) and not p[2].endswith("/ps"):
            out.append({"pid": int(p[0]), "cpu_pct": float(p[1]), "cmd": p[2][-60:]})
    return out


def machine():
    return {"time": datetime.datetime.now().isoformat(timespec="seconds"), "power": power(), "load_avg_1m_5m_15m": [round(x, 2) for x in os.getloadavg()],
            "swap_used_mb": swap_mb(), "memory_free_pct": int(re.search(r"(\d+)%", sh("memory_pressure").splitlines()[-1]).group(1))}


def gate(power_wait_s=600, busy_wait_s=60):
    g = {"power": power(), "decisions": []}
    good = {"source": "AC Power", "low_power_mode": False}
    if g["power"] != good:
        g["decisions"].append(f"not on AC or low power mode on: waited {power_wait_s} s and checked again")
        time.sleep(power_wait_s)
        g["power"] = power()
        if g["power"] != good:
            g["decisions"].append("still not on AC with low power mode off: timed run skipped")
            return g, False
    for _ in range(3):
        b = busy()
        if not b: break
        g["decisions"].append({"deferred_s": busy_wait_s, "busy": b})
        time.sleep(busy_wait_s)
    g["busy_at_start"] = busy()
    g["started_while_busy"] = bool(g["busy_at_start"])
    if g["started_while_busy"]: g["decisions"].append("3 deferrals used: started while busy")
    return g, True


def stats(x):
    x = np.asarray(x, dtype=np.float64)
    if x.size == 0: return {"n": 0}
    return {"n": int(x.size), "mean_s": round(float(x.mean()), 3), "median_s": round(float(np.median(x)), 3), "p95_s": round(float(np.percentile(x, 95)), 3),
            "max_s": round(float(x.max()), 3), "min_s": round(float(x.min()), 3)}


class BaseStore:
    """Base counts as flat files for point lookups: aid_b.bin / count.bin sorted by (aid_a, aid_b), offs.npy = row range per aid_a, top0.parquet = base top-20."""

    def __init__(self, base_path, d, step=50_000):
        self.d = d
        if not os.path.exists(os.path.join(d, "meta.json")): self.build(base_path, step)
        m = json.load(open(os.path.join(d, "meta.json")))
        assert m["base"] == os.path.basename(base_path)
        self.meta, self.hi = m, m["hi"]
        self.offs = np.load(os.path.join(d, "offs.npy"))
        self.AB = np.memmap(os.path.join(d, "aid_b.bin"), dtype=np.int32, mode="r")
        self.CNT = np.memmap(os.path.join(d, "count.bin"), dtype=np.int32, mode="r")
        self.top0 = pl.read_parquet(os.path.join(d, "top0.parquet"))
        n = np.bincount(self.top0["aid_a"].to_numpy(), minlength=self.hi).astype(np.int64)
        self.t_len, self.t_start = n, np.cumsum(n) - n

    def build(self, base_path, step):
        shutil.rmtree(self.d, ignore_errors=True); os.makedirs(self.d)
        t0 = time.time()
        base = pl.scan_parquet(base_path)
        hi = base.select(pl.col("aid_a").max()).collect().item() + 1
        n_per = np.zeros(hi + 1, dtype=np.int64); tops = []; rows = 0
        with open(os.path.join(self.d, "aid_b.bin"), "wb") as fb, open(os.path.join(self.d, "count.bin"), "wb") as fc:
            for lo in range(0, hi, step):
                c = base.filter((pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + step)).collect()
                if not c.select(pl.struct(KEY).is_sorted()).item(): c = c.sort(KEY)
                a = c["aid_a"].to_numpy()
                n_per[lo:lo + step] += np.bincount(a - lo, minlength=step)[:len(n_per[lo:lo + step])]
                c["aid_b"].cast(pl.Int32).to_numpy().tofile(fb); c["count"].cast(pl.Int32).to_numpy().tofile(fc)
                tops.append(top_k(norm(c), 20).with_columns(pl.col("count").cast(pl.Int32)))
                rows += c.height
        offs = np.zeros(hi + 1, dtype=np.int64); offs[1:] = np.cumsum(n_per[:hi])
        assert offs[-1] == rows
        np.save(os.path.join(self.d, "offs.npy"), offs)
        top0 = pl.concat(tops).sort(["aid_a", "rank"])
        top0.write_parquet(os.path.join(self.d, "top0.parquet"))
        json.dump({"base": os.path.basename(base_path), "hi": hi, "rows": rows, "top0_rows": top0.height, "items": int(top0["aid_a"].n_unique()),
                   "build_s": round(time.time() - t0, 1)}, open(os.path.join(self.d, "meta.json"), "w"))

    def lookup(self, a, b):
        a = a.astype(np.int64); b = b.astype(np.int64)
        ok = a < self.hi; ac = np.where(ok, a, 0)
        lo = np.where(ok, self.offs[ac], 0); end = np.where(ok, self.offs[ac + 1], 0); hi = end.copy()
        while True:
            act = lo < hi
            if not act.any(): break
            mid = (lo + hi) >> 1
            right = act & (self.AB[np.where(act, mid, 0)] < b)
            lo = np.where(right, mid + 1, lo); hi = np.where(act & ~right, mid, hi)
        found = lo < end; idx = np.where(found, lo, 0)
        found &= self.AB[idx] == b
        return np.where(found, self.CNT[idx], 0).astype(np.int64)

    def top_rows(self, items):
        it = items[items < self.hi].astype(np.int64)
        l = self.t_len[it]; tot = int(l.sum())
        if tot == 0: return pl.DataFrame(schema=TOP_SCHEMA)
        idx = np.repeat(self.t_start[it] - (np.cumsum(l) - l), l) + np.arange(tot)
        return self.top0[idx].cast(TOP_SCHEMA)


class Refresher:
    """Per micro-batch: add the batch's delta counts, re-rank only items that got new pairs (candidates: base top-20 rows + pairs with test-week counts)."""

    def __init__(self, store, out_dir):
        self.s, self.out = store, out_dir
        shutil.rmtree(out_dir, ignore_errors=True); os.makedirs(out_dir)
        self.cum = pl.DataFrame(schema=CUM_SCHEMA)
        self.cur = pl.DataFrame(schema=TOP_SCHEMA)

    def apply(self, bid, files):
        t0 = time.time()
        d = norm(pl.read_parquet(files).group_by(KEY).agg(pl.col("n").sum().alias("count"))).rename({"count": "n"}) if files else pl.DataFrame(schema={"aid_a": pl.Int32, "aid_b": pl.Int32, "n": pl.Int64})
        t1 = time.time()
        new_keys = lists_changed = 0
        if d.height:
            j = d.join(self.cum, on=KEY, how="left")
            old = j.filter(pl.col("base").is_not_null()).select(*KEY, (pl.col("n") + pl.col("n_right")).alias("n"), "base")
            new = j.filter(pl.col("base").is_null()).select(*KEY, "n")
            new = new.with_columns(pl.Series("base", self.s.lookup(new["aid_a"].to_numpy(), new["aid_b"].to_numpy()), dtype=pl.Int64))
            new_keys = new.height
            self.cum = pl.concat([self.cum.join(d, on=KEY, how="anti"), old, new])
            touched = d.select("aid_a").unique()
            cd = self.cum.join(touched, on="aid_a", how="semi").select(*KEY, (pl.col("n") + pl.col("base")).alias("count"))
            b0 = self.s.top_rows(touched["aid_a"].to_numpy())
            fresh = top_k(pl.concat([cd, b0.join(cd, on=KEY, how="anti").select(*KEY, "count")]), 20)
            seen = self.cur.join(touched, on="aid_a", how="semi")
            prev = pl.concat([seen, b0.join(seen.select("aid_a").unique(), on="aid_a", how="anti")])
            jj = lists(fresh).join(lists(prev).rename({"aid_b": "old"}), on="aid_a", how="left")
            lists_changed = jj.filter(pl.col("old").is_null() | (pl.col("aid_b") != pl.col("old"))).height
            self.cur = pl.concat([self.cur.join(touched, on="aid_a", how="anti"), fresh])
        else:
            touched, fresh = pl.DataFrame(schema={"aid_a": pl.Int32}), pl.DataFrame(schema=TOP_SCHEMA)
        t2 = time.time()
        path = os.path.join(self.out, f"batch_id={bid}.parquet")
        fresh.write_parquet(path + ".tmp"); os.replace(path + ".tmp", path)
        t3 = time.time()
        return {"batch_id": bid, "delta_pairs": int(d["n"].sum()), "delta_keys": d.height, "new_keys_looked_up_in_base": new_keys, "items_touched": touched.height,
                "lists_changed": lists_changed, "rows_written": fresh.height, "t_pick": t0, "t_written": t3,
                "read_s": round(t1 - t0, 4), "compute_s": round(t2 - t1, 4), "write_s": round(t3 - t2, 4), "refresh_s": round(t3 - t0, 4)}


def verify(store, base_path, deltas_dir, upd_dir, cur, step=50_000):
    """Incremental top-20 rebuilt from the written files (base top-20 + last written list per item) vs a from-scratch top-20 of base + all deltas."""
    files = sorted(glob.glob(os.path.join(upd_dir, "batch_id=*.parquet")), key=lambda f: int(re.search(r"batch_id=(\d+)", f).group(1)))
    upd = pl.concat([pl.read_parquet(f).with_columns(pl.lit(int(re.search(r"batch_id=(\d+)", f).group(1))).alias("bid")) for f in files])
    last = upd.join(upd.group_by("aid_a").agg(pl.col("bid").max()), on=["aid_a", "bid"], how="semi").select(list(TOP_SCHEMA)).cast(TOP_SCHEMA)
    files_equal_memory = canon(last).equals(canon(cur))
    cum = norm(pl.scan_parquet(os.path.join(deltas_dir, "**", "*.parquet")).group_by(KEY).agg(pl.col("n").sum().alias("count")).collect())
    base = pl.scan_parquet(base_path)
    hi = max(store.hi, int(cum["aid_a"].max() or 0) + 1)
    touched = last.select("aid_a").unique()
    rows_inc = rows_dir = bad_chunks = diff_rows = 0
    for lo in range(0, hi, step):
        f = (pl.col("aid_a") >= lo) & (pl.col("aid_a") < lo + step)
        direct = canon(top_k(add(norm(base.filter(f).collect()), cum.filter(f)), 20))
        t0 = store.top0.filter(f).cast(TOP_SCHEMA)
        inc = canon(pl.concat([t0.join(touched, on="aid_a", how="anti"), last.filter(f)]))
        rows_inc += inc.height; rows_dir += direct.height
        if not inc.equals(direct):
            bad_chunks += 1
            diff_rows += inc.join(direct, on=list(TOP_SCHEMA), how="anti").height + direct.join(inc, on=list(TOP_SCHEMA), how="anti").height
    return {"what": "incremental = base top-20 (top0.parquet) with each touched item's list replaced by its last written per-batch update file; direct = top-20 of base + all stream deltas computed from scratch",
            "update_files": len(files), "items_with_updated_list": touched.height, "written_files_equal_in_memory_state": files_equal_memory,
            "incremental_rows": rows_inc, "direct_rows": rows_dir, "chunks_differing": bad_chunks, "rows_differing": diff_rows,
            "delta_pairs_total": int(cum["count"].sum()), "delta_keys_total": cum.height,
            "equal": bad_chunks == 0 and rows_inc == rows_dir and files_equal_memory}


def kafka_ts(topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": BROKER, "group.id": f"e2e_{time.time()}", "enable.auto.commit": False})
    out, types = {}, set()
    for p in c.list_topics(topic).topics[topic].partitions:
        hi = c.get_watermark_offsets(TopicPartition(topic, p))[1]
        arr = np.zeros(hi, dtype=np.int64); n = idle = 0
        c.assign([TopicPartition(topic, p, 0)])
        while n < hi and idle < 5:
            ms = c.consume(20000, timeout=5)
            idle = 0 if ms else idle + 1
            for m in ms:
                ty, ts = m.timestamp(); types.add(ty); arr[m.offset()] = ts; n += 1
        assert n == hi, f"partition {p}: read {n} of {hi}"
        out[p] = arr
    c.close()
    return out, sorted(types)


def iso_s(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def policies():
    out = {"formula": "mean lag = interval / 2 + refresh time, in real-time seconds; interval / 2 is derived (mean wait of an event arriving uniformly within the interval), refresh time is measured",
           "rows": []}
    for name, interval in (("hourly", 3600), ("daily", 86400)):
        f = os.path.join(FRESH, "results", f"interval_time_{name}_100pct.json")
        if os.path.exists(f):
            s = json.load(open(f))["incremental_summary"]
            out["rows"].append({"policy": name, "interval_s": interval, "interval_half_s_derived": interval / 2, "refresh_time_s_measured": s["median_s"],
                                "refresh_time_source": f"progress/freshness/results/interval_time_{name}_100pct.json, incremental_summary.median_s (count matrix, 100% sample, incremental refresh compute, {s['steps']} steps; no snapshot write)",
                                "mean_lag_s": round(interval / 2 + s["median_s"], 2)})
    fs = [os.path.join(RES, f"f5_refresh_r{i}.json") for i in (1, 2, 3)]
    if all(os.path.exists(f) for f in fs):
        x = sorted(s["refresh_s"] + s["snapshot_write_s"] for f in fs for s in json.load(open(f))["per_refresh"])
        med = float(np.median(x))
        out["rows"].append({"policy": "hourly", "interval_s": 3600, "interval_half_s_derived": 1800.0, "refresh_time_s_measured": round(med, 3),
                            "refresh_time_source": f"progress/streaming/results/f5_refresh_r1..3.json, median of refresh_s + snapshot_write_s over {len(x)} hourly refreshes (20% sample, compute + full snapshot write)",
                            "mean_lag_s": round(1800 + med, 2)})
    return out


def versions():
    import pyspark, confluent_kafka
    return {"python": platform.python_version(), "polars": pl.__version__, "pyspark": pyspark.__version__, "confluent_kafka": str(confluent_kafka.version()), "numpy": np.__version__,
            "spark_kafka_package": "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 (set in stream_job.py)",
            "kafka_image": sh("docker", "inspect", "-f", "{{.Config.Image}}", "otto-kafka").strip(),
            "java": subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0], "os": platform.platform(), "cpu_count": os.cpu_count(),
            "polars_threads": pl.thread_pool_size()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="e2e_lag")
    ap.add_argument("--mod", type=int, default=100)
    ap.add_argument("--start-h", type=float, default=0.0)
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--speed", type=float, default=100.0)
    ap.add_argument("--trigger-s", type=float, default=5.0)
    ap.add_argument("--cores", type=int, default=4)
    ap.add_argument("--partitions", type=int, default=4)
    ap.add_argument("--driver-mem", default="4g")
    ap.add_argument("--base", default="")
    ap.add_argument("--store", default="")
    ap.add_argument("--out", default="")
    ap.add_argument("--offline-run", default="", help="no Kafka/Spark: replay the delta folders of an existing run through the refresher (functional test, timings not comparable)")
    ap.add_argument("--max-pending", type=int, default=12)
    ap.add_argument("--swap-limit-mb", type=float, default=1200)
    ap.add_argument("--no-gate", action="store_true")
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--decision", action="append", default=[])
    ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
    a = ap.parse_args()
    base_path = a.base or os.path.expanduser(f"~/data/otto/freshness_out/base_counts_{a.mod}pct.parquet")
    store_dir = a.store or os.path.join(a.root, f"e2e_base_store_{a.mod}pct")
    out = a.out or os.path.join(RES, f"{a.tag}.json")
    upd_dir = os.path.join(a.root, f"{a.tag}_top20")
    R = {"what": "end-to-end update lag: producer send -> micro-batch delta written -> incremental top-20 update written; all times are wall-clock seconds at the replay speed",
         "sample": f"session % 100 < {a.mod}", "base": os.path.basename(base_path), "decisions": list(a.decision), "versions": versions()}

    def save():
        json.dump(R, open(out, "w"), indent=1)

    t = time.time()
    built = not os.path.exists(os.path.join(store_dir, "meta.json"))
    store = BaseStore(base_path, store_dir)
    R["base_store"] = {**store.meta, "dir": store_dir, "built_in_this_run": built, "load_or_build_s": round(time.time() - t, 1),
                       "note": "prepared once before the stream: flat files of the base counts for point lookups of (aid_a, aid_b) and the base top-20; no knowledge of the replayed events is used"}
    ref = Refresher(store, upd_dir)
    per = []

    if a.offline_run:
        deltas = os.path.join(a.root, a.offline_run, "deltas")
        ids = sorted(int(re.search(r"batch_id=(\d+)", d).group(1)) for d in glob.glob(os.path.join(deltas, "batch_id=*")))
        for bid in ids: per.append(ref.apply(bid, glob.glob(os.path.join(deltas, f"batch_id={bid}", "*.parquet"))))
        R["mode"] = f"offline functional test over the delta folders of run {a.offline_run}"
        R["refresh"] = {"batches": len(per), "refresh_s": stats([p["refresh_s"] for p in per]), "compute_s": stats([p["compute_s"] for p in per]),
                        "items_touched_median": float(np.median([p["items_touched"] for p in per])), "items_touched_max": max(p["items_touched"] for p in per)}
        R["top20_check"] = verify(store, base_path, deltas, upd_dir, ref.cur)
        R["per_batch"] = per
        save(); print(json.dumps({k: v for k, v in R.items() if k != "per_batch"}, indent=1))
        shutil.rmtree(upd_dir, ignore_errors=True)
        return

    _, sl = load_slice(PQ, a.start_h, a.hours, a.mod)
    name, topic = f"{a.tag}_run", f"{a.tag}_{int(time.time())}"
    run_dir = os.path.join(a.root, name); deltas = os.path.join(run_dir, "deltas")
    sj, pj, ej = (os.path.join(RES, f"{a.tag}_{x}.json") for x in ("stream", "producer", "equality"))
    for f in (sj, pj, ej):
        if os.path.exists(f): os.remove(f)
    R.update({"mode": "live replay", "speed": a.speed, "slice": sl, "trigger_s": a.trigger_s, "watermark": "10 minutes (stream_job.py default)", "cores": a.cores,
              "kafka_partitions": a.partitions, "driver_mem": a.driver_mem, "topic": topic,
              "stream": "progress/streaming/stream_job.py run unchanged as a subprocess; the refresher runs in this process alongside it (Polars, all cores)",
              "kafka_topics_before": topic_list()})
    if a.no_gate:
        g, ok = {"power": power(), "decisions": ["gate skipped (--no-gate, smoke test)"], "started_while_busy": None}, True
    else:
        g, ok = gate()
    R["measurement"] = g
    if not ok:
        R["skipped"] = True; save(); print("skipped: power"); return
    R["machine_before"] = machine()
    swap0 = R["machine_before"]["swap_used_mb"]
    procs, abort = [], None
    log = open(os.path.join(a.root, f"{a.tag}.log"), "w")
    try:
        assert topics("--create", "--topic", topic, "--partitions", str(a.partitions), "--replication-factor", "1").returncode == 0, "topic create failed"
        st = subprocess.Popen([sys.executable, os.path.join(HERE, "stream_job.py"), "--topic", topic, "--run", name, "--out", sj, "--driver-mem", a.driver_mem, "--cores", str(a.cores),
                               "--root", a.root, "--expect", str(sl["events"]), "--trigger", f"{a.trigger_s:g} seconds", "--timeout-s", str(a.hours * 3600 / a.speed * 4 + 900)],
                              stdout=log, stderr=log, start_new_session=True)
        procs.append(st)
        t = time.time()
        while not os.path.exists(os.path.join(run_dir, "checkpoint", "metadata")):
            assert st.poll() is None and time.time() - t < 180, "stream did not start"
            time.sleep(0.5)
        pr = subprocess.Popen([sys.executable, os.path.join(HERE, "producer.py"), "--topic", topic, "--out", pj, "--speed", str(a.speed), "--start-h", str(a.start_h),
                               "--hours", str(a.hours), "--mod", str(a.mod)], stdout=log, stderr=log)
        procs.append(pr)
        nxt, last_check, max_pending, swap_max = 0, time.time(), 0, swap0
        ok_dir = lambda b: os.path.exists(os.path.join(deltas, f"batch_id={b}", "_SUCCESS"))
        while True:
            if ok_dir(nxt):
                pending = 1
                while ok_dir(nxt + pending): pending += 1
                max_pending = max(max_pending, pending)
                d = os.path.join(deltas, f"batch_id={nxt}")
                s = ref.apply(nxt, glob.glob(os.path.join(d, "*.parquet")))
                s["t_delta_written"] = os.stat(os.path.join(d, "_SUCCESS")).st_mtime
                s["pending_at_pick"] = pending
                per.append(s); nxt += 1
                if pending > a.max_pending:
                    abort = f"refresher fell behind: {pending} delta batches waiting at batch {nxt - 1} (limit {a.max_pending})"; break
            elif st.poll() is not None:
                break
            else:
                time.sleep(0.02)
            if time.time() - last_check > 10:
                last_check = time.time(); sw = swap_mb(); swap_max = max(swap_max, sw)
                if sw - swap0 > a.swap_limit_mb:
                    abort = f"swap grew {swap0} -> {sw} MB (limit +{a.swap_limit_mb:g} MB)"; break
        R["refresher_max_pending_batches"] = max_pending
        R["swap_used_mb_max_seen"] = swap_max
        if abort:
            R["aborted"] = abort
        else:
            assert st.returncode == 0, "stream failed, see " + log.name
            assert pr.wait() == 0, "producer failed"
        R["machine_after"] = machine()
        R["measurement"]["power_end"] = power()
        R["measurement"]["busy_at_end"] = busy()
        R["swap_growth_mb"] = round(R["machine_after"]["swap_used_mb"] - swap0, 1)
        R["per_batch"] = per
        if abort:
            R["refresh_so_far"] = {"batches": len(per), "refresh_s": stats([p["refresh_s"] for p in per]),
                                   "delta_to_top20_s": stats([p["t_written"] - p["t_delta_written"] for p in per])}
            save(); print("ABORTED:", abort); return

        S, P = json.load(open(sj)), json.load(open(pj))
        B = sorted(S["batches"], key=lambda b: b["batchId"])
        by = {p["batch_id"]: p for p in per}
        ts, ts_types = kafka_ts(topic)
        prev = {p: 0 for p in ts}; c1, c2, tot, cb = [], [], [], []
        for b in B:
            s = by[b["batchId"]]
            end = iso_s(b["timestamp"]) + b["triggerExecution_ms"] / 1000
            for p in ts:
                e = b["endOffset"][topic][str(p)]
                send = ts[p][prev[p]:e] / 1000; prev[p] = e
                c1.append(s["t_delta_written"] - send); c2.append(np.full(send.size, s["t_written"] - s["t_delta_written"]))
                tot.append(s["t_written"] - send); cb.append(end - send)
        c1, c2, tot, cb = (np.concatenate(x) for x in (c1, c2, tot, cb))
        nzb = [by[b["batchId"]] for b in B]
        R["stream_summary"] = {k: S[k] for k in ("wall_s", "batches_with_data", "input_rows", "rows_dropped_by_watermark", "pairs_total", "pairs_cross_batch", "distinct_keys",
                                                 "batch_ms_median", "batch_ms_p95", "state_rows_last", "trigger", "watermark_delay")}
        R["producer_summary"] = {k: P[k] for k in ("wall_s", "produced_events_per_s", "delivery_errors", "t_start", "t_end")}
        R["timestamps"] = {
            "t_send": f"Kafka record timestamp of each event (timestamp types seen: {ts_types}; 1 = CreateTime, set by the producer client when produce() is called), read back from the topic after the run, ms resolution",
            "t_delta_written": "modification time of the _SUCCESS file in the micro-batch's deltas/batch_id=N folder (written by Spark as the last step of the batch's Parquet write)",
            "t_top20_written": "time.time() in the refresher right after the batch's top-20 update file (changed items only) is written and renamed into place",
            "event_to_batch": "events are assigned to micro-batches by the per-partition end offsets in the stream's progress log",
            "clock": "all three are taken on this machine's clock (producer, Spark and refresher run on the host)"}
        R["latency_events"] = {"events": int(tot.size), "sampling": "every event of the replay (no subsampling)", "micro_batches_with_data": len(B),
                               "micro_batch_folders_refreshed": len(per),
                               "1_send_to_delta_written_s": stats(c1), "2_delta_written_to_top20_written_s": stats(c2), "3_total_send_to_top20_written_s": stats(tot),
                               "for_comparison_send_to_batch_end_s": {**stats(cb), "note": "bench.py latency() definition: progress timestamp + triggerExecution (includes the commit after the write)"}}
        R["refresh_per_batch"] = {"batches": len(nzb), "note": "micro-batches with input rows; refresh_s = read delta + compute + write update file",
                                  "refresh_s": stats([p["refresh_s"] for p in nzb]), "read_s": stats([p["read_s"] for p in nzb]), "compute_s": stats([p["compute_s"] for p in nzb]),
                                  "write_s": stats([p["write_s"] for p in nzb]),
                                  "wait_before_pick_s": {**stats([p["t_pick"] - p["t_delta_written"] for p in nzb]), "note": "delta written -> refresher starts on it (20 ms poll + time spent on the previous batch)"},
                                  "items_touched": {"mean": round(float(np.mean([p["items_touched"] for p in nzb])), 1), "median": float(np.median([p["items_touched"] for p in nzb])),
                                                    "p95": float(np.percentile([p["items_touched"] for p in nzb], 95)), "max": max(p["items_touched"] for p in nzb)},
                                  "lists_changed_total": sum(p["lists_changed"] for p in nzb), "rows_written_total": sum(p["rows_written"] for p in nzb),
                                  "batches_refresh_over_trigger": sum(p["refresh_s"] > a.trigger_s for p in nzb)}
        R["kept_up"] = max_pending <= 2
        save()

        eq = subprocess.run([sys.executable, os.path.join(HERE, "equality_test.py"), "--runs", name, "--out", ej, "--start-h", str(a.start_h), "--hours", str(a.hours), "--mod", str(a.mod),
                             "--root", a.root], capture_output=True, text=True, cwd=HERE)
        assert eq.returncode == 0, eq.stderr[-2000:]
        E = json.load(open(ej))
        R["count_check"] = {"tool": "progress/streaming/equality_test.py (reference: progress/freshness/sliding.py pair_counts, Polars)", "reference": E["reference"], "stream": E["runs"][name],
                            "equal": E["all_equal"], "file": f"progress/streaming/results/{a.tag}_equality.json"}
        save()
        if not E["all_equal"]:
            R["stopped"] = "stream delta counts differ from the reference; B1 stopped here"; save(); print("STOP: counts differ"); return
        R["top20_check"] = verify(store, base_path, deltas, upd_dir, ref.cur)
        R["policies_derived"] = policies()
        save()
        print(json.dumps({k: v for k, v in R.items() if k != "per_batch"}, indent=1))
    finally:
        for p in procs:
            if p.poll() is None:
                try: os.killpg(p.pid, signal.SIGKILL) if p is procs[0] else p.kill()
                except ProcessLookupError: pass
        topics("--delete", "--topic", topic)
        R["kafka_topics_after"] = topic_list()
        if not a.keep:
            shutil.rmtree(run_dir, ignore_errors=True); shutil.rmtree(upd_dir, ignore_errors=True)
        R["cleanup"] = {"topic_deleted": topic not in R["kafka_topics_after"], "run_dir_removed": not os.path.exists(run_dir), "top20_updates_dir_removed": not os.path.exists(upd_dir)}
        save()


if __name__ == "__main__":
    main()
