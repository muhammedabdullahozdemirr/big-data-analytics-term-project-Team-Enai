import os, sys, json, time, glob, shutil, signal, subprocess, argparse
import polars as pl
from slices import load_slice, PQ

ap = argparse.ArgumentParser()
ap.add_argument("--topic", required=True)
ap.add_argument("--run", required=True)
ap.add_argument("--base-run", default="")
ap.add_argument("--out", required=True)
ap.add_argument("--hours", type=float, default=1.0)
ap.add_argument("--mod", type=int, default=100)
ap.add_argument("--speed", type=float, default=100.0)
ap.add_argument("--kill-after-commits", type=int, required=True)
ap.add_argument("--kill-timeout-s", type=float, default=120)
ap.add_argument("--driver-mem", default="4g")
ap.add_argument("--root", default=os.path.expanduser("~/data/otto/streaming"))
a = ap.parse_args()

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(os.path.dirname(HERE), "results", "streaming")
RUN = os.path.join(a.root, a.run); DELTAS = os.path.join(RUN, "deltas"); CKPT = os.path.join(RUN, "checkpoint")
N = load_slice(PQ, 0.0, a.hours, a.mod)[1]["events"]
shutil.rmtree(RUN, ignore_errors=True)


def ids(sub):
    return sorted(int(f) for f in os.listdir(os.path.join(CKPT, sub)) if f.isdigit()) if os.path.isdir(os.path.join(CKPT, sub)) else []


def delta_ids():
    return sorted(int(d.split("=")[1]) for d in os.listdir(DELTAS) if d.startswith("batch_id=")) if os.path.isdir(DELTAS) else []


def offsets_text(b):
    return open(os.path.join(CKPT, "offsets", str(b))).read()


def consumed(b):
    return sum(sum(v.values()) for v in json.loads(offsets_text(b).strip().split("\n")[-1]).values())


def delta_state(b):
    d = os.path.join(DELTAS, f"batch_id={b}")
    files = glob.glob(os.path.join(d, "*.parquet"))
    return {"dir_exists": os.path.isdir(d), "write_complete": os.path.exists(os.path.join(d, "_SUCCESS")),
            "pairs": int(pl.scan_parquet(files).select(pl.col("n").sum()).collect().item() or 0) if files else None}


def stream(extra, out):
    return subprocess.Popen([sys.executable, os.path.join(HERE, "stream_job.py"), "--topic", a.topic, "--run", a.run, "--out", out, "--driver-mem", a.driver_mem,
                             "--timeout-s", "7200", "--root", a.root] + extra, start_new_session=True)


prod = subprocess.Popen([sys.executable, os.path.join(HERE, "producer.py"), "--topic", a.topic, "--out", os.path.join(RES, f"{a.run}_producer.json"),
                         "--speed", str(a.speed), "--hours", str(a.hours), "--mod", str(a.mod)])
s1 = stream(["--resume", "--expect", str(N)], os.path.join(RES, f"{a.run}_stream_killed.json"))
while len(ids("commits")) < a.kill_after_commits:
    assert s1.poll() is None, "stream ended before the kill point"
    time.sleep(0.2)
t_end = time.time() + a.kill_timeout_s
while time.time() < t_end:
    c = ids("commits")
    if os.path.exists(os.path.join(DELTAS, f"batch_id={c[-1] + 1}", "_SUCCESS")): break
    time.sleep(0.001)
os.killpg(s1.pid, signal.SIGKILL); s1.wait(); time.sleep(2)

com, off = ids("commits"), ids("offsets")
pending = [b for b in off if b not in com]
K = {"signal": "SIGKILL to the whole process group (python driver, JVM, python workers)", "exit_code": s1.returncode,
     "batches_committed": len(com), "last_committed_batch": com[-1], "events_consumed_by_committed_batches": consumed(com[-1]),
     "batches_planned_not_committed": pending, "delta_dirs_before_restart": len(delta_ids()),
     "uncommitted_delta_before_restart": {str(b): delta_state(b) for b in pending}}
saved = {b: offsets_text(b) for b in pending}
print(json.dumps(K), flush=True)

s2 = stream(["--resume", "--expect", str(N - K["events_consumed_by_committed_batches"])], os.path.join(RES, f"{a.run}_stream.json"))
assert s2.wait() == 0 and prod.wait() == 0
S = json.load(open(os.path.join(RES, f"{a.run}_stream.json")))
first = S["batches"][0]
com2 = ids("commits")
A = {"first_batch_after_restart": first["batchId"], "first_batch_input_rows": first["numInputRows"],
     "batches_reprocessed": [b for b in pending if b >= first["batchId"]],
     "reprocessed_offsets_unchanged": all(offsets_text(b) == saved[b] for b in pending),
     "reprocessed_delta_after_restart": {str(b): delta_state(b) for b in pending},
     "last_committed_batch": com2[-1], "delta_dirs": len(delta_ids()),
     "delta_batch_ids_are_0_to_last_committed": delta_ids() == list(range(com2[-1] + 1)), "input_rows_after_restart": S["input_rows"],
     "input_rows_before_plus_after": K["events_consumed_by_committed_batches"] + S["input_rows"], "events_in_slice": N,
     "rows_dropped_by_watermark_after_restart": S["rows_dropped_by_watermark"], "pairs_total": S["pairs_total"], "distinct_keys": S["distinct_keys"]}
was = sum(v["pairs"] or 0 for v in K["uncommitted_delta_before_restart"].values() if v["write_complete"])
A["pairs_total_if_sink_appended_instead_of_overwriting"] = S["pairs_total"] + was
R = {"run": a.run, "topic": a.topic, "hours": a.hours, "session_mod_lt": a.mod, "speed": a.speed, "kill": K, "after_restart": A}
if a.base_run:
    sc = lambda r: pl.scan_parquet(os.path.join(a.root, r, "deltas", "**", "*.parquet"))
    KEY = ["aid_a", "aid_b"] + (["hour"] if "hour" in sc(a.base_run).collect_schema().names() else [])
    rd = lambda r: sc(r).group_by(KEY).agg(pl.col("n").sum()).collect()
    x, y = rd(a.run), rd(a.base_run).rename({"n": "n_base"})
    j = x.join(y, on=KEY, how="full", coalesce=True)
    bad = j.filter(pl.col("n").is_null() | pl.col("n_base").is_null() | (pl.col("n") != pl.col("n_base"))).height
    R["vs_uninterrupted_run"] = {"run": a.base_run, "compared_on": KEY, "rows": x.height, "rows_base": y.height,
                                 "pairs": int(x["n"].sum()), "pairs_base": int(y["n_base"].sum()), "rows_differing": bad, "equal": bad == 0}
json.dump(R, open(a.out, "w"), indent=1); print(json.dumps(R, indent=1))
