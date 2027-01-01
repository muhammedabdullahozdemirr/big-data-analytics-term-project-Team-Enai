import json, glob, gzip, math, os, re, collections, statistics as st
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath

J = lambda p: json.load(open(p))
def runs(pre): return [r for r in (J(f) for f in sorted(rglob(f"{pre}_r?.json"))) if "timings" in r]
comp = lambda r: round(r["timings"]["total_s"] - r["timings"]["session_s"], 1)
sd = lambda v: round(st.stdev(v), 1) if len(v) > 1 else None
LED = J(rp("cluster_ledger.json")); RATE = {e["name"]: e["usd_per_h"] for e in LED}
DEC = J(lp("overnight_n4_decisions.json")) if os.path.exists(lp("overnight_n4_decisions.json")) else []
PLAT = J(rp("cpu_platforms_past_clusters.json"))["clusters"] if os.path.exists(rp("cpu_platforms_past_clusters.json")) else {}
E6 = J(rp("e6_summary.json"))["summary"]
PROJ = "projeksiyon, ölçüm değil"


def workers(r): return {k: v for k, v in r.get("node_usage", {}).items() if "-w-" in k} or r.get("node_usage", {})
def lost(r): return sum(1 for e in r.get("eventlog", {}).get("executors", {}).values() if "removed_epoch" in e)
def platforms(r):
    cp = r.get("cpu_platforms") or {}; w = {k: v for k, v in cp.items() if "-w-" in k} or cp
    return sorted({f'{v["cpu_platform"]} ({v["machine_type"]})' for v in w.values()}) or sorted({y for x in PLAT.get(r["cluster"]["name"], {}).values() for y in x})


def group(rs):
    if not rs: return None
    c = [comp(r) for r in rs]; t = [r["timings"]["total_s"] for r in rs]; el = [r["eventlog"]["totals"] for r in rs if "totals" in r.get("eventlog", {})]
    nu = [v for r in rs for v in workers(r).values()]; rate = RATE.get(rs[0]["cluster"]["name"])
    return dict(n=len(rs), labels=[r["label"] for r in rs], compute_runs_s=c, compute_mean_s=round(st.mean(c), 1), compute_std_s=sd(c), total_mean_s=round(st.mean(t), 1),
                shuffle_gb=round(st.mean(x["shuffle_write_gb"] for x in el), 2) if el else None, disk_spill_gb=round(st.mean(x["disk_spill_gb"] for x in el), 2) if el else None,
                node_mem_peak_gib=max((v["mem_used_peak_gib"] for v in nu), default=None), node_mem_total_gib=nu[0]["mem_total_gib"] if nu else None,
                node_disk_peak_gib=max((v["disk_used_peak_gib"] for v in nu), default=None), node_disk_total_gib=nu[0]["disk_total_gib"] if nu else None,
                executors_lost_per_run=[lost(r) for r in rs], usd_per_h=rate, usd_per_run=round(st.mean(r["submit_wall_s"] for r in rs) * rate / 3600, 3) if rate else None,
                cluster=rs[0]["cluster"]["name"], worker_disk_gb=rs[0]["cluster"].get("worker_disk_gb"), cpu_platforms=sorted({p for r in rs for p in platforms(r)}),
                partitions=rs[0]["conf"]["shuffle_partitions"], aqe=rs[0]["conf"]["aqe"],
                executor_setting=f'{rs[0]["conf"].get("spark.executor.memory")} x {rs[0]["conf"].get("spark.executor.cores")} cores', fingerprint_rows=sorted({r["fingerprint"]["rows"] for r in rs}))


def eff(rows, key="workers"):
    ok = [r for r in rows if r.get("compute_mean_s")]
    if not ok: return None
    b = min(ok, key=lambda r: r[key])
    for r in ok:
        r["base_workers"] = b[key]; r["speedup_vs_base"] = round(b["compute_mean_s"] / r["compute_mean_s"], 3); r["efficiency"] = round(r["speedup_vs_base"] / (r[key] / b[key]), 3)
    return b[key]


# ---------- experiment 1: worker scaling on n2-standard-2 ----------
SRC = {2: "n4_w2_n2std2_x{k}", 3: "n4_w3_n2std2_x{k}", 4: "e6_w4_n2std2_x{k}", 5: "n4_w5_n2std2_x{k}"}
scal = {}; bases = {}
for k in (1, 4):
    rows = []
    for w in (2, 3, 4, 5):
        g = group(runs(SRC[w].format(k=k)))
        rows.append(dict(scale=k, workers=w, source="E6 night" if w == 4 else "n4 night", **(g or {"n": 0, "status": "not run"})))
    bases[k] = eff(rows); scal[f"x{k}"] = rows
extra4 = {"n4_fault_base_r1 (same night as fault runs)": group(runs("n4_fault_base")), "i2 pack-key off, 1x": group(runs("i2_w4_n2std2_x1_packoff")), "i2 pack-key off, 4x": group(runs("i2_w4_n2std2_x4_packoff"))}
e1 = {}
for pct in (25, 100):
    rows = [dict(pct=pct, workers=w, **group(runs(f"e1_w{w}_e2std2_p{pct}"))) for w in (2, 3, 4, 5) if runs(f"e1_w{w}_e2std2_p{pct}")]
    eff(rows); e1[f"p{pct}"] = rows
notes = {"efficiency": "speedup = compute time of the base worker count / compute time; efficiency = speedup / (workers / base workers)",
         "base_4x": f"{bases[4]} workers" + ("" if bases[4] == 2 else " (the 2-worker 4x run is missing, so 3 workers is the base)"), "base_1x": f"{bases[1]} workers",
         "four_worker_points": "4-worker points are the E6 runs (earlier night, same layout); the 1x point is a single run. Other undisturbed 4-worker runs on the same layout are listed under other_4_worker_runs and are not used for the efficiency columns",
         "w5_disk": "5-worker cluster has 54 GB worker disks instead of 55 GB (SSD_TOTAL_GB quota 300 GB)",
         "w2_4x_disk": "2-worker 4x cluster has 110 GB worker disks instead of 55 GB (shuffle files of 4x data do not fit 55 GB on two workers); pd-balanced throughput grows with disk size, so this point may be slightly favoured",
         "hardware_difference": "n4/E6 rows: n2-standard-2 workers pinned to Intel Ice Lake, 55 GB pd-balanced, partitions 64 x scale. E1 rows: e2-standard-2 workers (CPU platform as recorded), 40 GB disks, 64 partitions, 25% and 100% of 1x data. The two families are different hardware and must not be compared in absolute time",
         "e6_4x_executor_loss": "the E6 4-worker 4x runs lost 1, 2 and 0 executors; no executor was lost in the n4 scaling runs (see executors_lost_per_run)"}
json.dump(dict(notes=notes, n2_standard_2=scal, other_4_worker_runs=extra4, e1_e2_standard_2=e1, decisions=[d for d in DEC if "5-worker" in str(d) or "2-worker" in str(d) or "w2" in str(d)]), open(rp("scaling_4x.json"), "w"), indent=1, ensure_ascii=False)

# ---------- experiment 2: one larger machine ----------
hm = group(runs("n4_single_n2hm8_x4")); hr = runs("n4_single_n2hm8_x4")
def e6row(key, name):
    s = E6[key]; r0 = s["runs"][0]
    return dict(config=name, source=f"e6_summary.json:{key}", n=s["n"], compute_mean_s=s["compute_mean_s"], compute_std_s=s["compute_std_s"], total_mean_s=s["total_mean_s"], shuffle_gb=s["shuffle_gb"], disk_spill_gb=s["spill_gb"],
                node_mem_peak_gib=s["mem_peak_gib"], node_mem_total_gib=r0["mem_total_gib"], node_disk_peak_gib=s["disk_peak_gib"], node_disk_total_gib=s["disk_total_gib"], executors_lost_per_run=s["executors_lost"],
                usd_per_h=r0["usd_per_h"], usd_per_run=round(st.mean(x["usd"] for x in s["runs"]), 3), executor_setting=r0["exec"], driver=r0["driver"])
hrows = [dict(config="1 x n2-highmem-8 (8 vCPU, 64 GB)", source="n4 night", driver=hr[0]["conf"]["spark.driver.memory"], executor_instances=hr[0]["conf"]["spark.executor.instances"],
              executor_jvm_heap_peak_gib=max(r["eventlog"]["peak_summary_gib"]["JVMHeapMemory"] for r in hr), **hm),
         e6row("w4_n2std2_x4", "4 x n2-standard-2 (8 vCPU, 32 GB in workers)"), e6row("single_n2std8_tuned_x4", "1 x n2-standard-8 tuned (8 vCPU, 32 GB)")]
fail = J(rp("e6_single_failures.json")) if os.path.exists(rp("e6_single_failures.json")) else None
b = hrows[0]["compute_mean_s"]
for r in hrows: r["compute_vs_highmem"] = round(r["compute_mean_s"] / b, 3); r["usd_per_run_vs_highmem"] = round(r["usd_per_run"] / hrows[0]["usd_per_run"], 3)
json.dump(dict(notes={"data": "4x data (867 M events), 256 shuffle partitions, AQE off, count matrix", "price": "n2-highmem-8 hourly rate in the ledger is built from the list price (0.524096 $/h assumed) plus the Dataproc fee; not checked against billing. n2-standard-8 rate taken as 4 x n2-standard-2 (not verified)",
                             "usd_per_run": "mean submit wall time x hourly rate of the cluster; cluster start-up and idle time are not included", "mem_peak": "node sampler: MemTotal - MemAvailable, page cache not included; for the cluster this is the highest single worker",
                             "default_single_n2std8_4x": "the default-setting n2-standard-8 run failed at 4x (driver OOM-killed); see e6_single_failures.json"},
               rows=hrows, e6_single_default_4x_failure=fail, decisions=[d for d in DEC if "highmem" in str(d)]), open(rp("highmem_single.json"), "w"), indent=1, ensure_ascii=False)

# ---------- experiment 3: fault injection ----------
def scan(r):
    t0 = r["t_start_epoch"]; te = collections.Counter(); per = collections.defaultdict(collections.Counter); sub = []; done = {}; rem = []; add = []
    for line in gzip.open(evpath(r["eventlog"]["path"]), "rt"):
        e = json.loads(line); ev = e.get("Event")
        if ev == "SparkListenerTaskEnd": te[e["Task End Reason"]["Reason"]] += 1; per[f'{e["Stage ID"]}.{e["Stage Attempt ID"]}'][e["Task End Reason"]["Reason"]] += 1
        elif ev == "SparkListenerStageSubmitted": i = e["Stage Info"]; sub.append(dict(stage=i["Stage ID"], attempt=i["Stage Attempt ID"], tasks=i["Number of Tasks"]))
        elif ev == "SparkListenerStageCompleted":
            i = e["Stage Info"]; done[f'{i["Stage ID"]}.{i["Stage Attempt ID"]}'] = dict(start_s=round(i["Submission Time"] / 1000 - t0, 1), end_s=round(i["Completion Time"] / 1000 - t0, 1), failed="Failure Reason" in i, failure=(i.get("Failure Reason") or "").split("\n")[0][:120] or None)
        elif ev == "SparkListenerExecutorRemoved": rem.append(dict(executor=e["Executor ID"], s_after_job_start=round(e["Timestamp"] / 1000 - t0, 1), reason=re.sub(r"\s+", " ", e["Removed Reason"])[:170]))
        elif ev == "SparkListenerExecutorAdded": add.append(dict(executor=e["Executor ID"], s_after_job_start=round(e["Timestamp"] / 1000 - t0, 1), host=e["Executor Info"]["Host"].split(".")[0]))
    rem = [x for i, x in enumerate(rem) if x not in rem[:i]]
    return dict(task_ends=dict(te), tasks_not_successful=sum(v for k, v in te.items() if k != "Success"), task_ends_by_stage_attempt={k: dict(v) for k, v in per.items() if set(v) != {"Success"} or not k.endswith(".0")},
                stage_attempts_submitted=len(sub), resubmitted_stage_attempts=[s for s in sub if s["attempt"] > 0], tasks_in_resubmitted_attempts=sum(s["tasks"] for s in sub if s["attempt"] > 0),
                stage_times=done, executors_removed=rem, executors_added=add)
def hdfs(o):
    if not o or not o.get("output"): return None
    t = o["output"]; g = lambda p: (re.search(p, t) or [None, None])[1]
    return dict(status=g(r"path '/' is (\w+)"), missing_blocks=g(r"Missing blocks:\s+(\d+)"), corrupt_blocks=g(r"Corrupt blocks:\s+(\d+)"), under_replicated_blocks=g(r"Under replicated blocks: (\d+)"),
                live_datanodes=g(r"Live datanodes \((\d+)\)"), dead_datanodes=g(r"Dead datanodes \((\d+)\)"), dfs_replication=g(r"dfs.replication=(\d+)"), yarn_nodes_total=g(r"Total Nodes:(\d+)"))
base = J(rp("n4_fault_base_r1.json")); e6c = E6["w4_n2std2_x1"]["compute_mean_s"]; sb = scan(base); FP = ("rows", "sum_count", "s1", "s2", "h")
def frun(label, kind):
    r = J(rp(f"{label}.json")); inj = J(rp(f"{label}_injection.json")); s = scan(r); t0 = r["t_start_epoch"]
    pair = s["stage_times"].get("2.0", {}); ti = float((re.search(r"\bt=([\d.]+)", inj.get("inject_output", "")) or [0, inj["t_inject_start"]])[1])
    return dict(label=label, kind=kind, target=inj["target"], job_finished=inj["job_finished"], job_rc=inj["job_rc"],
                fingerprint_equal_to_base=all(r["fingerprint"][k] == base["fingerprint"][k] for k in FP) and r["topk"] == base["topk"], fingerprint_rows=r["fingerprint"]["rows"],
                total_s=r["timings"]["total_s"], compute_s=comp(r), timings=r["timings"], compute_lost_vs_same_cluster_base_s=round(comp(r) - comp(base), 1), compute_lost_vs_e6_1x_s=round(comp(r) - e6c, 1),
                injection_s_after_submit=round(ti - inj["t_submit"], 1), injection_s_after_job_start=round(ti - t0, 1), pair_stage_window_s_after_job_start=[pair.get("start_s"), pair.get("end_s")],
                injection_inside_pair_stage=bool(pair) and pair["start_s"] <= ti - t0 <= pair["end_s"], timing_method=inj["timing_method"], inject_output=re.sub(r"WARNING:.*", "", inj.get("inject_output", ""), flags=re.S).strip(),
                hdfs_during_job=hdfs(inj.get("hdfs_during_job")), hdfs_after_job=hdfs(inj.get("hdfs_after_job")), stage_wall_s={k: [sb["stage_times"][k]["end_s"] - sb["stage_times"][k]["start_s"], round(v["end_s"] - v["start_s"], 1)] for k, v in s["stage_times"].items() if k in sb["stage_times"]},
                slowest_task_s_by_stage={k: round(v["task_max_ms"] / 1000, 1) for k, v in r["eventlog"]["stages"].items() if v["task_max_ms"] > 40000}, **{k: v for k, v in s.items() if k != "stage_times"})
miss = J(rp("n4_fault_kill_attempt1_missed.json")) if os.path.exists(rp("n4_fault_kill_attempt1_missed.json")) else None
aud = J(rp("n4_fault_stop_vm_audit.json")) if os.path.exists(rp("n4_fault_stop_vm_audit.json")) else None
hb = J(rp("n4_fault_hdfs_before.json")) if os.path.exists(rp("n4_fault_hdfs_before.json")) else None
led = [e for e in LED if e["name"] == "otto-n4f"]
fault = dict(notes={"setup": "1x data, 4 x n2-standard-2 (cluster otto-n4f), 64 partitions, AQE off; all runs on the same cluster in one night", "time_lost": "difference in compute time (total - session start); negative means the disturbed run was not slower than the base",
                    "e6_1x_base": f"E6 4-worker 1x compute {e6c} s (single run, earlier night)", "stage_wall_s": "per stage attempt: [base run, this run] wall seconds",
                    "stop_auto_recreate": "Dataproc deleted the stopped worker VM and created a new one with the same name (see vm_audit); the job continued on the replacement", "slow_tasks": "in the VM-stop run a few tasks of the two write stages took 70-80 s (median 4-7 s); the cause was not established from the logs"},
             base=dict(label=base["label"], total_s=base["timings"]["total_s"], compute_s=comp(base), fingerprint_rows=base["fingerprint"]["rows"], task_ends=sb["task_ends"], stage_attempts_submitted=sb["stage_attempts_submitted"], executors_removed=sb["executors_removed"]),
             hdfs_before_injection=hdfs(hb) or hb, executor_kill=frun("n4_fault_kill_r1", "pkill -9 of executor processes on one worker"), vm_stop=frun("n4_fault_stop_r1", "gcloud compute instances stop of one worker VM"),
             missed_first_kill_attempt=dict(label=miss["label"], total_s=miss["timings"]["total_s"], compute_s=comp(miss), note="pkill ran after the job had ended (0 executors found); undisturbed run, not counted as a fault run") if miss else None,
             vm_audit=aud, cluster_deletion=[{k: e.get(k) for k in ("name", "verified_deleted", "left_vms", "left_disks")} for e in led],
             ssh_key_cleanup=J(rp("n4_ssh_key_cleanup.json")) if os.path.exists(rp("n4_ssh_key_cleanup.json")) else None, decisions=[d for d in DEC if "kill" in str(d) or "stop" in str(d)])
json.dump(fault, open(rp("fault_injection.json"), "w"), indent=1, ensure_ascii=False)

# ---------- projection to 13x ----------
def fit(pts):
    ks = [p[0] for p in pts]; ts = [p[1] for p in pts]; n = len(pts); mk, mt = sum(ks) / n, sum(ts) / n
    b = sum((k - mk) * (t - mt) for k, t in pts) / sum((k - mk) ** 2 for k in ks); a = mt - b * mk
    lk = [math.log(k) for k in ks]; lt = [math.log(t) for t in ts]; ml, mlt = sum(lk) / n, sum(lt) / n
    p = sum((x - ml) * (y - mlt) for x, y in zip(lk, lt)) / sum((x - ml) ** 2 for x in lk); c = math.exp(mlt - p * ml)
    return dict(points=[dict(scale=k, compute_mean_s=t) for k, t in pts], n_points=n, linear=dict(intercept_s=round(a, 1), slope_s_per_x=round(b, 1), max_abs_residual_s=round(max(abs(a + b * k - t) for k, t in pts), 1)),
                power=dict(coefficient_s=round(c, 1), exponent=round(p, 3), max_abs_residual_s=round(max(abs(c * k ** p - t) for k, t in pts), 1)),
                projected_13x_s=dict(linear=round(a + 13 * b), power=round(c * 13 ** p)), projected_13x_h=dict(linear=round((a + 13 * b) / 3600, 2), power=round(c * 13 ** p / 3600, 2)), label=PROJ)
series = {"cluster 4 x n2-standard-2": ([(k, E6[f"w4_n2std2_x{k}"]["compute_mean_s"]) for k in (1, 2, 4)], E6["w4_n2std2_x4"]["runs"][0]["usd_per_h"]),
          "single 1 x n2-standard-8 tuned": ([(k, E6[f"single_n2std8_tuned_x{k}"]["compute_mean_s"]) for k in (1, 2, 4)], E6["single_n2std8_tuned_x4"]["runs"][0]["usd_per_h"])}
for w in (2, 3, 5):
    pts = [(k, r["compute_mean_s"]) for k in (1, 4) for r in scal[f"x{k}"] if r["workers"] == w and r.get("compute_mean_s")]
    if len(pts) == 2: series[f"cluster {w} x n2-standard-2 (two points only)"] = (pts, RATE.get(f"otto-n4w{w}"))
proj = {}
for name, (pts, rate) in series.items():
    f = fit(pts); f["usd_per_h"] = rate
    if rate: f["projected_13x_usd_per_run"] = {k: round(v * rate / 3600, 2) for k, v in f["projected_13x_s"].items()}
    proj[name] = f
res = {}
for name, key in (("cluster 4 x n2-standard-2, per worker", "w4_n2std2"), ("single 1 x n2-standard-8 tuned", "single_n2std8_tuned")):
    d = [(k, E6[f"{key}_x{k}"]["disk_peak_gib"]) for k in (1, 2, 4)]; s = [(k, E6[f"{key}_x{k}"]["shuffle_gb"]) for k in (1, 2, 4)]
    fd, fs = fit(d), fit(s)
    res[name] = dict(disk_peak_gib_points=d, disk_total_gib=E6[f"{key}_x4"]["disk_total_gib"], projected_13x_disk_peak_gib=round(fd["linear"]["intercept_s"] + 13 * fd["linear"]["slope_s_per_x"], 1),
                     shuffle_gb_points=s, projected_13x_shuffle_gb=round(fs["linear"]["intercept_s"] + 13 * fs["linear"]["slope_s_per_x"], 1), label=PROJ)
json.dump(dict(label=PROJ, notes={"what": "least-squares fits of mean compute time against data scale (1x, 2x, 4x), evaluated at 13x; nothing at 13x was run", "13x": "13x = 52 weeks / 4 weeks of the OTTO train set, taken as about one year of traffic; the 2x and 4x data are copies of the same four weeks with shifted ids, so a real year may behave differently",
                                  "models": "linear: T = a + b k; power: T = c k^p (fit in log-log). Both are given; with three points neither can be validated beyond 4x", "partitions": "measured runs use 64 x scale shuffle partitions; the projection assumes the same rule (832 at 13x)",
                                  "limits": "the time projection assumes disks and memory are large enough at 13x. The projected disk use below is larger than the disks used in the measured runs, so the measured configurations would not run 13x unchanged",
                                  "highmem": "1 x n2-highmem-8 was measured only at 4x, so no fit is made for it", "cost": "projected compute seconds x hourly rate; start-up time not included"},
               time=proj, resources=res, highmem_4x_measured=dict(compute_mean_s=hm["compute_mean_s"], n=hm["n"])), open(rp("projection.json"), "w"), indent=1, ensure_ascii=False)

for k in (1, 4):
    for r in scal[f"x{k}"]: print(f'x{k} w{r["workers"]}', r.get("n"), r.get("compute_mean_s"), r.get("compute_std_s"), r.get("speedup_vs_base"), r.get("efficiency"), r.get("disk_spill_gb"), r.get("node_mem_peak_gib"), r.get("node_disk_peak_gib"), r.get("usd_per_run"))
for r in hrows: print(r["config"], r["n"], r["compute_mean_s"], r["compute_std_s"], r["disk_spill_gb"], r["node_mem_peak_gib"], r["node_disk_peak_gib"], r["usd_per_h"], r["usd_per_run"])
for k in ("executor_kill", "vm_stop"):
    f = fault[k]; print(k, f["job_finished"], f["fingerprint_equal_to_base"], f["compute_s"], f["compute_lost_vs_same_cluster_base_s"], f["injection_inside_pair_stage"], f["task_ends"], f["tasks_in_resubmitted_attempts"], f["hdfs_during_job"], f["hdfs_after_job"])
for k, v in proj.items(): print(k, v["linear"], v["power"], v["projected_13x_h"], v.get("projected_13x_usd_per_run"))
print(res)
