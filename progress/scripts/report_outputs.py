import json, glob, os, statistics as st, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__)); P = os.path.dirname(HERE); R = f"{P}/results"; OUT = os.environ.get("REPORT_OUT", f"{P}/report"); EDA = f"{os.path.dirname(P)}/eda"
J = lambda p: json.load(open(p))
def runs(pre, d=R): return [r for r in (J(f) for f in sorted(glob.glob(f"{d}/{pre}_r?.json"))) if "timings" in r]
comp = lambda r: r["timings"]["total_s"] - r["timings"]["session_s"]
mean = lambda v: st.mean(v)
sd = lambda v: st.stdev(v) if len(v) > 1 else 0.0
ms = lambda v, f="{:.0f}": f"{f.format(mean(v))} ± {f.format(sd(v))}"
LED = J(f"{R}/cluster_ledger.json"); RATE = {e["name"]: e["usd_per_h"] for e in LED}
DEATH = J(f"{R}/executor_death_causes.json") if os.path.exists(f"{R}/executor_death_causes.json") else {}
LOST = {c["label"]: 0 for v in DEATH.values() for c in v.get("containers", {}).values()}
for v in DEATH.values():
    for c in v.get("containers", {}).values(): LOST[c["label"]] += 1
def node(rs, key):
    wk = [v for r in rs for k, v in r.get("node_usage", {}).items() if "-w-" in k] or [v for r in rs for v in r.get("node_usage", {}).values()]
    return (max(v[key + "_used_peak_gib"] for v in wk), wk[0][key + "_total_gib"]) if wk else (None, None)
def cost(rs): return mean([r["submit_wall_s"] for r in rs]) * RATE[rs[0]["cluster"]["name"]] / 3600

PLAT = J(f"{R}/cpu_platforms_past_clusters.json")["clusters"] if os.path.exists(f"{R}/cpu_platforms_past_clusters.json") else {}
def plat(cl):
    v = PLAT.get(cl, {}); w = {k: x for k, x in v.items() if "-w-" in k} or v
    return " / ".join(sorted({y for x in w.values() for y in x})) or "unknown"
FACTS = []
def fact(sec, desc, val, src): FACTS.append((sec, desc, val, src))

CFG = [("2x e2-std-2", "e1_w2_e2std2_p100", 4), ("3x e2-std-2", "e1_w3_e2std2_p100", 6), ("4x e2-std-2", "e1_w4_e2std2_p100", 8), ("5x e2-std-2", "e1_w5_e2std2_p100", 10),
       ("4x e2-highmem-2", "e2_w4_e2hm2_p100", 8), ("4x n2-std-2", "e2_w4_n2std2_p100", 8), ("2x e2-std-4", "e2b_w2_e2std4_p100", 8), ("1x e2-std-8", "e2b_single_e2std8_p100", 8),
       ("4x e2-std-2, 1 exec/worker", "e1b_w4_e2std2_p100", 8)]
rows = {}
for name, pre, vcpu in CFG:
    rs = runs(pre)
    if not rs: continue
    c = [comp(r) for r in rs]; mem = node(rs, "mem"); e = [r["eventlog"]["totals"] for r in rs]
    rows[name] = dict(pre=pre, vcpu=vcpu, n=len(rs), comp=c, total=[r["timings"]["total_s"] for r in rs], spill=mean([x["disk_spill_gb"] for x in e]), shuffle=mean([x["shuffle_write_gb"] for x in e]),
                      mem=mem, cost=cost(rs), execs=sorted({f'{r.get("executor_target")} x {r["conf"]["spark.executor.cores"]} core, {r["conf"]["spark.executor.memory"]}' for r in rs}),
                      warm=[r.get("executor_warmup_target_s") for r in rs], rss=max(max(v.get("ProcessTreeJVMRSSMemory", 0) for k, v in r["eventlog"]["executor_peak_gib"].items() if k != "driver") for r in rs))
    src = f"progress/results/{pre}_r*.json"
    rows[name]["plat"] = plat(rs[0]["cluster"]["name"])
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: CPU platform of worker nodes (single node: the node); cluster", f'{rows[name]["plat"]}; {rs[0]["cluster"]["name"]}', "progress/results/cpu_platforms_past_clusters.json")
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: compute s (mean ± std, n={len(rs)})", ms(c), src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: total s", ms(rows[name]["total"]), src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: disk spill GB / shuffle write GB", f'{rows[name]["spill"]:.2f} / {rows[name]["shuffle"]:.2f}', src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: peak worker RAM GiB / total; executor peak RSS GiB", f"{mem[0]} / {mem[1]}; {rows[name]['rss']:.2f}", src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: executors; warm-up s; $/run", f'{"; ".join(rows[name]["execs"])}; {ms(rows[name]["warm"])}; {rows[name]["cost"]:.3f}', src)
on_ac = lambda r: all("AC Power" in r.get(k, {}).get("pmset_batt", "") and r.get(k, {}).get("lowpowermode", "").split()[-1:] == ["0"] for k in ("power_before", "power_after"))
lap_all = runs("lref_p100", f"{R}/local") + runs("lref2_p100", f"{R}/local"); lap = [r for r in lap_all if on_ac(r)]
for r in lap_all:
    fact("Laptop reference (M2 Pro, local[*], Spark 4.2.0)", f'{r["label"]}: compute s; power state; used', f'{comp(r):.1f}; {"AC power, Low Power Mode off (before and after the run)" if on_ac(r) else "not recorded"}; {"yes" if on_ac(r) else "no (only runs with a recorded AC power state are used)"}', f'progress/results/local/{r["label"]}.json')
if lap:
    lc = [comp(r) for r in lap]
    fact("Laptop reference (M2 Pro, local[*], Spark 4.2.0)", "compute s per run / mean", f'{", ".join(f"{x:.1f}" for x in lc)} / {mean(lc):.1f} ± {sd(lc):.1f}', "progress/results/local/lref2_p100_r*.json")
    fact("Laptop reference (M2 Pro, local[*], Spark 4.2.0)", "total s per run; disk spill GB; process RSS peak GiB; cores", f'{[r["timings"]["total_s"] for r in lap]}; {[r["eventlog"]["totals"]["disk_spill_gb"] for r in lap]}; {[r["process_tree_rss_peak_gib"] for r in lap]}; {lap[0]["conf"]["default_parallelism"]}', "progress/results/local/lref2_p100_r*.json")
e1 = {}
for pct in (25, 100):
    for w in (2, 3, 4, 5):
        rs = runs(f"e1_w{w}_e2std2_p{pct}")
        if rs: e1[(pct, w)] = [comp(r) for r in rs]
    for w in (2, 3, 4, 5):
        if (pct, w) in e1:
            sp = mean(e1[(pct, 2)]) / mean(e1[(pct, w)])
            fact("Cloud: E1 worker count", f"{pct}% data, {w} workers: compute s; speed-up vs 2 workers; efficiency", f"{ms(e1[(pct, w)])}; {sp:.2f}x; {sp / (w / 2) * 100:.0f}%", f"progress/results/e1_w{w}_e2std2_p{pct}_r*.json")
fpj = J(f"{R}/e1_w2_e2std2_p100_r1.json")
fact("Data and pair counts", "full train: distinct pairs / raw pairs", f'{fpj["fingerprint"]["rows"]:,} / {fpj["fingerprint"]["sum_count"]:,}', "progress/results/e1_w2_e2std2_p100_r1.json (fingerprint)")
for k, s in fpj["eventlog"]["stages"].items():
    if s["shuffle_write_bytes"] > 1e9: fact("Data and pair counts", f"stage {k} shuffle write GB ({s['tasks']} tasks)", f'{s["shuffle_write_bytes"] / 1e9:.3f}', "progress/results/e1_w2_e2std2_p100_r1.json (eventlog.stages)")

E3 = [("16", "e3_w4_e2std2_p100_sp16_aqeoff", 16), ("64", "e1_w4_e2std2_p100", 64), ("200", "e3_w4_e2std2_p100_sp200_aqeoff", 200), ("512", "e3_w4_e2std2_p100_sp512_aqeoff", 512), ("200 start, AQE on", "e3_w4_e2std2_p100_sp200_aqeon", 200)]
e3 = {}
for name, pre, sp in E3:
    rs = runs(pre)
    if not rs: continue
    e3[name] = (sp, [comp(r) for r in rs])
    t = [r["eventlog"]["totals"] for r in rs]
    fact("Cloud: E3 partitions (4x e2-std-2, full data)", f"{name} partitions: compute s; disk spill GB; tasks; lost executors per run",
         f'{ms(e3[name][1])}; {mean([x["disk_spill_gb"] for x in t]):.2f}; {mean([sum(s["tasks"] for s in r["eventlog"]["stages"].values()) for r in rs]):.0f}; {[LOST.get(r["label"], 0) for r in rs]}', f"progress/results/{pre}_r*.json")
cache_rows = []
for tag, pre0, wk in (("E5 (4x e2-std-2)", "e5_w4_e2std2_p100", "e2-standard-2"), ("E5b (4x e2-highmem-2)", "e5b_w4_e2hm2_p100", "e2-highmem-2")):
    for mode in ("none", "memory", "parquet"):
        rs = runs(f"{pre0}_{mode}")
        if not rs: continue
        t = [r["eventlog"]["totals"] for r in rs]; ca = [r["eventlog"].get("cache", {}) for r in rs]; mem = node(rs, "mem")
        row = dict(tag=tag, mode=mode, n=len(rs), comp=[comp(r) for r in rs], shuffle=mean([x["shuffle_write_gb"] for x in t]), spill=mean([x["disk_spill_gb"] for x in t]), lost=[LOST.get(r["label"], 0) for r in rs],
                   mem=mem, cost=cost(rs), cache_mem=mean([c.get("peak_memory_bytes", 0) for c in ca]) / 1e9, cache_disk=mean([c.get("peak_disk_bytes", 0) for c in ca]) / 1e9, emem=rs[0]["conf"]["spark.executor.memory"])
        cache_rows.append(row)
        fact("Cloud: caching (three matrices, full data)", f"{tag}, cache={mode}: compute s (n={len(rs)}); shuffle GB; disk spill GB; lost executors per run; peak worker RAM GiB; $/run; executor memory",
             f'{ms(row["comp"])}; {row["shuffle"]:.2f}; {row["spill"]:.2f}; {row["lost"]}; {mem[0]} / {mem[1]}; {row["cost"]:.3f}; {row["emem"]}', f"progress/results/{pre0}_{mode}_r*.json")
        if mode == "memory": fact("Cloud: caching (three matrices, full data)", f"{tag}, cache=memory: cached data peak in memory GB / on disk GB", f'{row["cache_mem"]:.2f} / {row["cache_disk"]:.2f}', f"progress/results/{pre0}_memory_r*.json (eventlog.cache)")
for cl, v in DEATH.items():
    if "error" not in v: fact("Executor deaths", f"{cl}: executors lost / Dataproc oom-killer log events / matched within 10 s / YARN memory-limit kills", f'{v["executors_lost"]} / {v["oom_killer_events"]} / {v["matched_to_oom_killer"]} / {v["yarn_memory_limit_kills"]}', "progress/results/executor_death_causes.json")
now = max(e.get("deleted") or e["created"] for e in LED)
fact("Cost and run counts", "total cluster spend $ (VM + Dataproc fee; disks and storage not included)", f'{sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in LED):.2f}', "progress/results/cluster_ledger.json")
cnt = {p: len(glob.glob(f"{R}/{p}_*_r?.json")) for p in ("e1", "e2", "e2b", "e3", "e5", "e5b", "e1b", "e6", "i2")}
fact("Cost and run counts", "benchmark runs per experiment / total (smoke and recall runs not counted)", f"{cnt} / {sum(cnt.values())}", "progress/results/e*_r?.json")

E6 = J(f"{R}/e6_summary.json") if os.path.exists(f"{R}/e6_summary.json") else None
E6N = {"w4_n2std2": "4x n2-std-2 (1 exec/worker, 5900m x 2 cores)", "single_n2std8": "1x n2-std-8, default setting", "single_n2std8_tuned": "1x n2-std-8, tuned setting", "single_e2std8": "1x e2-std-8, default setting (first attempt, Intel Broadwell)"}
e6 = {}
if E6:
    SEC = "Cloud: E6 data scaling (partitions 64 x scale, AQE off, count matrix)"; src = "progress/results/e6_summary.json"
    for key, v in E6["summary"].items():
        cfg, k = key.rsplit("_x", 1); k = int(k); r0 = v["runs"][0]; e6[(cfg, k)] = v; c = [r["compute_s"] for r in v["runs"]]
        fact(SEC, f"{E6N[cfg]}, {k}x data: compute s (n={v['n']}); total s; partitions", f'{ms(c) if len(c) > 1 else f"{c[0]:.0f} (single run)"}; {v["total_mean_s"]:.0f}; {r0["partitions"]}', src)
        fact(SEC, f"{E6N[cfg]}, {k}x data: shuffle GB; disk spill GB; peak node RAM GiB / total; peak disk GiB / total; lost executors per run; $/run",
             f'{v["shuffle_gb"]}; {v["spill_gb"]}; {v["mem_peak_gib"]} / {r0["mem_total_gib"]}; {v["disk_peak_gib"]} / {v["disk_total_gib"]}; {v["executors_lost"]}; {v["usd_per_run"]}', src)
        fact(SEC, f"{E6N[cfg]}, {k}x data: executor memory x cores; driver memory; CPU platforms", f'{r0["exec"]}; {r0["driver"]}; {", ".join(r0["platforms"]) or "Intel Broadwell (from Cloud Logging)"}', src)
    for cfg in ("w4_n2std2", "single_n2std8", "single_n2std8_tuned"):
        for a_, b_ in ((1, 2), (2, 4), (1, 4)):
            if (cfg, a_) in e6 and (cfg, b_) in e6: fact(SEC, f"{E6N[cfg]}: compute time ratio {b_}x / {a_}x data", f'{e6[(cfg, b_)]["compute_mean_s"] / e6[(cfg, a_)]["compute_mean_s"]:.2f}', src)
    for k in (1, 2, 4):
        for cfg in ("single_n2std8", "single_n2std8_tuned"):
            if (cfg, k) in e6 and ("w4_n2std2", k) in e6: fact(SEC, f"{k}x data, both Intel Ice Lake: cluster compute s / single node ({'tuned' if 'tuned' in cfg else 'default'}) compute s", f'{e6[("w4_n2std2", k)]["compute_mean_s"] / e6[(cfg, k)]["compute_mean_s"]:.2f}', src)
    for x in E6["failed_runs"]: fact(SEC, f'failed run {x["label"]} ({x["setting"]} setting, attempt {x["attempt"]}): Dataproc oom-killer events; killed process', f'{len(x["oom_killer_events"] or [])}; {"driver JVM (-Xmx8192m)" if any("-Xmx8192m" in o["message"] for o in x["oom_killer_events"] or []) else "see file"}', "progress/results/e6_single_failures.json")
    for x in E6["executor_deaths"]: fact(SEC, f'lost executor in {x["label"]}: exit code; named in Dataproc oom-killer log; node; YARN memory-limit kills', f'{x["exit"]}; {bool(x["oom_killer_names_container"])}; {x["oom_killer_node"]}; {x["yarn_pmem_limit_kill"]}', src)
    for k, v in E6["notes"].items(): fact(SEC, f"note: {k}", v, src)
    if "1x e2-std-8" in rows and ("single_e2std8", 1) in e6:
        fact("Single node vs cluster and CPU platform", "1x e2-std-8 (E2b, 3 runs): compute s; CPU platform", f'{ms(rows["1x e2-std-8"]["comp"])}; {rows["1x e2-std-8"]["plat"]}', "progress/results/e2b_single_e2std8_p100_r*.json, cpu_platforms_past_clusters.json")
        fact("Single node vs cluster and CPU platform", "1x e2-std-8 (same settings, 28 Nov, 1 run): compute s; CPU platform", f'{e6[("single_e2std8", 1)]["compute_mean_s"]:.0f}; Intel Broadwell', "progress/results/e6_single_e2std8_x1_r1.json, cpu_platforms_past_clusters.json")
        for n_ in ("4x e2-std-2", "4x e2-std-2, 1 exec/worker", "2x e2-std-4", "4x n2-std-2"):
            if n_ in rows: fact("Single node vs cluster and CPU platform", f"{n_}: compute s; CPU platform; ratio to E2b single node (CPU platforms differ)", f'{ms(rows[n_]["comp"])}; {rows[n_]["plat"]}; {mean(rows[n_]["comp"]) / mean(rows["1x e2-std-8"]["comp"]):.2f}', "progress/results/*.json, cpu_platforms_past_clusters.json")
        fact("Single node vs cluster and CPU platform", "same CPU platform (Intel Ice Lake), 1x data: 4x n2-std-2 compute s / 1x n2-std-8 default compute s = ratio", f'{e6[("w4_n2std2", 1)]["compute_mean_s"]:.0f} / {e6[("single_n2std8", 1)]["compute_mean_s"]:.0f} = {e6[("w4_n2std2", 1)]["compute_mean_s"] / e6[("single_n2std8", 1)]["compute_mean_s"]:.2f}', src)
        fact("Single node vs cluster and CPU platform", "same CPU platform (Intel Broadwell), 1x data: 4x e2-std-2 1 exec/worker compute s / 1x e2-std-8 compute s (1 run) = ratio", f'{mean(rows["4x e2-std-2, 1 exec/worker"]["comp"]):.0f} / {e6[("single_e2std8", 1)]["compute_mean_s"]:.0f} = {mean(rows["4x e2-std-2, 1 exec/worker"]["comp"]) / e6[("single_e2std8", 1)]["compute_mean_s"]:.2f}', src)
I2 = J(f"{R}/i2_summary.json") if os.path.exists(f"{R}/i2_summary.json") else None
if I2:
    SEC = "Cloud: I2 packed pair key (4x n2-std-2, Intel Ice Lake, 1 exec/worker, partitions 64 x scale, AQE off)"; src = "progress/results/i2_summary.json"; i2 = I2["summary"]
    for key, v in i2.items():
        k, pk = key[1:].split("_pack"); c = v["compute_runs_s"]; nm_ = f"{k}x data, key {'packed (one int64)' if pk == 'on' else 'unpacked (two ints)'}"
        fact(SEC, f"{nm_}: compute s (n={v['n']}); runs", f'{ms(c) if len(c) > 1 else f"{c[0]:.0f} (single run)"}; {c}', src)
        fact(SEC, f"{nm_}: total shuffle GB; pair-stage shuffle GB; disk spill GB; peak worker RAM GiB; peak disk GiB; executors removed per run; $/run",
             f'{v["shuffle_gb"]:.2f}; {v["largest_stage_shuffle_gb"]:.2f}; {v["spill_gb"]:.2f}; {v["mem_peak_gib"]}; {v["disk_peak_gib"]}; {v["executors_removed"]}; {v["usd_per_run"]:.3f}', src)
    for k in ("1", "4"):
        a_, b_ = i2.get(f"x{k}_packoff"), i2.get(f"x{k}_packon")
        if a_ and b_:
            fact(SEC, f"{k}x data, packed vs unpacked: total shuffle change; pair-stage shuffle change; compute time change", f'{(b_["shuffle_gb"] / a_["shuffle_gb"] - 1) * 100:+.1f}%; {(b_["largest_stage_shuffle_gb"] / a_["largest_stage_shuffle_gb"] - 1) * 100:+.1f}%; {(b_["compute_mean_s"] / a_["compute_mean_s"] - 1) * 100:+.1f}%', src)
    fact(SEC, "all runs of a scale give the same fingerprint and top-20", json.dumps(I2["all_runs_same_fingerprint_and_topk"]), src)
    for x in I2["executors_removed"]: fact(SEC, f'executor removed in {x["label"]}: reason; exit code; named in Dataproc oom-killer log; s after start', f'{x["reason"][:40]}; {x["exit"]}; {x["named_in_oom_killer_log"]}; {x["t_after_start_s"]}', src)
    for k, v in I2["notes"].items(): fact(SEC, f"note: {k}", v, src)
IM = J(f"{R}/i2_memory.json") if os.path.exists(f"{R}/i2_memory.json") else None
if IM:
    SEC = "Cloud: I2 memory and executor loss"; src = "progress/results/i2_memory.json"
    for key, v in IM["summary"].items():
        k, pk = key[1:].split("_pack"); nm_ = f"{k}x data, key {'packed' if pk == 'on' else 'unpacked'}"; pg, pa = v["stages"]["pair_gen"], v["stages"]["pair_agg_write"]
        fact(SEC, f"{nm_}: peak worker RAM GiB per run; peak executor JVM RSS GiB per run; peak executor JVM heap GiB per run", f'{v["worker_mem_peak_max_gib_runs"]}; {v["executor_jvm_rss_peak_max_gib_runs"]}; {v["executor_jvm_heap_peak_max_gib_runs"]}', src)
        fact(SEC, f"{nm_}: disk spill GB; memory spill GB; GC s; executor deaths per run; stage resubmissions per run; failed tasks per run", f'{v["disk_spill_gb_mean"]:.2f}; {v["memory_spill_gb_mean"]:.1f}; {v["gc_s_mean"]:.1f}; {v["executor_deaths_runs"]}; {v["stage_resubmissions_runs"]}; {v["failed_tasks_runs"]}', src)
        fact(SEC, f"{nm_}: pair generation stage wall s; shuffle write GB; memory spill GB; disk spill GB | pair aggregation stage wall s", f'{pg["wall_mean_s"]:.0f}; {pg["shuffle_write_gb"]:.2f}; {pg["memory_spill_gb"]:.1f}; {pg["disk_spill_gb"]:.2f} | {pa["wall_mean_s"]:.0f}', src)
    for k, v in IM["packed_minus_unpacked"].items():
        fact(SEC, f"{k[1:]}x data, packed minus unpacked: compute s; pair generation stage wall s; pair aggregation stage wall s", f'{v["compute_s"]:+.0f}; {v["stage_wall_s"]["pair_gen"]:+.0f}; {v["stage_wall_s"]["pair_agg_write"]:+.0f}', src)
    for r in IM["runs"]:
        for x in r["executor_deaths"]:
            fact(SEC, f'executor death in {r["label"]}: stage; s after app start; s into stage / stage wall s; tasks lost; run time of lost tasks s; replacement executor after s; host RAM used before death GiB / total; dead executor peak JVM RSS GiB',
                 f'{x["stage"]}; {x["t_after_app_start_s"]:.0f}; {x["s_into_stage"]:.0f} / {x["stage_wall_s"]:.0f}; {x["tasks_lost"]}; {x["lost_task_run_s"]:.1f}; {x["replacement_added_after_s"]:.1f}; {x["host_mem_used_last_60s_max_gib"]} / {x["host_mem_total_gib"]}; {x["dead_executor_jvm_rss_peak_gib"]}', src)
    for k in ("node_mem", "node_mem_series_missing", "executor_peaks", "death_cost"): fact(SEC, f"note: {k}", IM["notes"][k], src)
WD = J(f"{R}/why_distributed.json") if os.path.exists(f"{R}/why_distributed.json") else None
if WD:
    SEC = "Why distributed: scaling table and data funnel"; src = "progress/results/why_distributed.json"
    for r in WD["scaling_table"]:
        if r["status"] == "ok":
            sdv = "" if r["compute_std_s"] is None else f' ± {r["compute_std_s"]:.0f}'
            fact(SEC, f'{r["config_name"]}, {r["scale"]}x data: compute s (n); disk spill GB; peak node RAM GiB; executors lost per run', f'{r["compute_mean_s"]:.0f}{sdv} (n={r["n"]}); {r["disk_spill_gb"]}; {r["peak_node_ram_gib"]}; {r["executors_lost_per_run"]}', src)
        else: fact(SEC, f'{r["config_name"]}, {r["scale"]}x data', f'{r["status"]}; attempts {r["attempts"]}; s from submit to failure {r["s_from_submit_to_failure"]}', src)
    l = WD["laptop_reference"]; fact(SEC, f'{l["config_name"]}, 1x data: compute s (n); runs', f'{l["compute_mean_s"]} ± {l["compute_std_s"]} (n={l["n"]}); {l["compute_runs_s"]}', src)
    for f in WD["data_funnel"]: fact(SEC, f'funnel: {f["step"]}', "; ".join(f"{k} {v:,}" if isinstance(v, int) else f"{k} {v}" for k, v in f.items() if k not in ("step", "source", "measured", "note")) + f' [{f["source"]}]' + (f' (note: {f["note"]})' if f.get("note") else ""), src)
    for k, v in WD["notes"].items(): fact(SEC, f"note: {k}", v, src)
SA = J(f"{R}/shuffle_anatomy.json") if os.path.exists(f"{R}/shuffle_anatomy.json") else None
if SA:
    SEC = "Shuffle anatomy by stage (from event logs)"; src = "progress/results/shuffle_anatomy.json"
    for g, v in SA["groups"].items():
        t = v["totals"]; ps = v["first_pair_stage"]
        fact(SEC, f'{g}: compute s; total shuffle GB; disk spill GB; memory spill GB; same stage layout in all runs', f'{v["compute_mean_s"]}; {t["shuffle_write_gb"]:.2f}; {t["disk_spill_gb"]:.2f}; {t["memory_spill_gb"]:.1f}; {v["same_stage_layout_in_all_runs"]}', src)
        fact(SEC, f'{g}: first pair stage: shuffle records written; per raw pair; shuffle GB; bytes per record', f'{ps["shuffle_records_written"]:,}; {ps["records_per_raw_pair"]}; {ps["shuffle_write_gb"]:.2f}; {ps["bytes_per_record"]}', src)
        for x in v["stages"]:
            fact(SEC, f'{g} | {x["phase"]} | {x["role"]}: wall s; shuffle write GB; shuffle read GB; disk spill GB; memory spill GB; shuffle records written; output records', f'{x["wall_s"]:.0f}; {x["shuffle_write_gb"]:.2f}; {x["shuffle_read_gb"]:.2f}; {x["disk_spill_gb"]:.2f}; {x["memory_spill_gb"]:.1f}; {x["shuffle_records_written"]:,}; {x["output_records"]:,}', src)
    for k in ("role_rule", "values", "pair_stage_ratio"): fact(SEC, f"note: {k}", SA["notes"][k], src)
    for k, v in SA["notes"]["roles"].items(): fact(SEC, f"role: {k}", v, src)
CR = J(f"{R}/combiner_ratio.json") if os.path.exists(f"{R}/combiner_ratio.json") else None
if CR:
    SEC = "Combiner (local pre-aggregation) count, laptop"; src = "progress/results/combiner_ratio.json"
    for k, v in CR.items():
        fact(SEC, f'{v["data"]}, {v["partitions"]} partitions: raw pairs; rows after local pre-aggregation; ratio; global distinct pairs; rows sent per distinct pair; per-partition ratio min / median / max',
             f'{v["raw_pairs"]:,}; {v["rows_after_local_preaggregation"]:,}; {v["ratio_rows_sent_per_raw_pair"]}; {v["global_distinct_pairs"]:,}; {v["rows_sent_per_global_distinct_pair"]}; {v["per_partition_ratio_min_median_max"]}', src)
        fact(SEC, f'{v["data"]}: note: partition rule', v["partition_rule"], src)
GE = J(f"{R}/gcp_log_evidence/index.json") if os.path.exists(f"{R}/gcp_log_evidence/index.json") else None
if GE:
    SEC = "Cloud Logging evidence (saved copies)"; src = "progress/results/gcp_log_evidence/index.json"
    for k, v in GE["files"].items(): fact(SEC, f"{k}: entries returned by the query; lines kept", f'{v["entries_returned"]}; {v["lines_kept"]}', src)
    byrun = {}
    for l in GE["lines"]:
        if l["kind"] != "cpu_platform": byrun.setdefault((l["kind"], l.get("run")), []).append(l["timestamp"])
    for (kind, run), ts in sorted(byrun.items(), key=lambda x: str(x[0])): fact(SEC, f"{kind} lines for run {run}", len(ts), src)
opt = lambda n: J(f"{R}/{n}.json") if os.path.exists(f"{R}/{n}.json") else None
S4 = opt("scaling_4x")
if S4:
    SEC = "Worker scaling at 1x and 4x data (n2-standard-2, Ice Lake)"; src = "progress/results/scaling_4x.json"
    for k, rs in S4["n2_standard_2"].items():
        for r in rs:
            if not r.get("compute_mean_s"): fact(SEC, f'{k}, {r["workers"]} workers', "not run", src); continue
            sdv = "" if r["compute_std_s"] is None else f' ± {r["compute_std_s"]:.0f}'
            fact(SEC, f'{k} data, {r["workers"]} workers ({r["source"]}, worker disk {r["worker_disk_gb"]} GB): compute s (n); speedup vs {r["base_workers"]} workers; efficiency; disk spill GB; peak worker RAM GiB; peak worker disk GiB; executors lost per run; $ per run',
                 f'{r["compute_mean_s"]:.0f}{sdv} (n={r["n"]}); {r["speedup_vs_base"]}; {r["efficiency"]}; {r["disk_spill_gb"]}; {r["node_mem_peak_gib"]}; {r["node_disk_peak_gib"]}; {r["executors_lost_per_run"]}; {r["usd_per_run"]}', src)
    for k, rs in S4["e1_e2_standard_2"].items():
        for r in rs: fact(SEC, f'E1 (e2-standard-2, different hardware), {r["pct"]}% of 1x data, {r["workers"]} workers: compute s (n); speedup vs 2 workers; efficiency', f'{r["compute_mean_s"]:.0f} ± {r["compute_std_s"] or 0:.0f} (n={r["n"]}); {r["speedup_vs_base"]}; {r["efficiency"]}', src)
    for k, v in S4["other_4_worker_runs"].items():
        if v: fact(SEC, f"other 4-worker run group, not used for efficiency: {k}: compute s (n)", f'{v["compute_mean_s"]} (n={v["n"]})', src)
    for k, v in S4["notes"].items(): fact(SEC, f"note: {k}", v, src)
HS = opt("highmem_single")
if HS:
    SEC = "One larger machine vs cluster at 4x data"; src = "progress/results/highmem_single.json"
    for r in HS["rows"]:
        sdv = "" if r["compute_std_s"] is None else f' ± {r["compute_std_s"]:.0f}'
        fact(SEC, f'{r["config"]} [{r["source"]}]: compute s (n); disk spill GB; shuffle GB; peak node RAM GiB / total; peak node disk GiB; executors lost per run; $ per hour; $ per run; executor setting; driver',
             f'{r["compute_mean_s"]:.0f}{sdv} (n={r["n"]}); {r["disk_spill_gb"]}; {r["shuffle_gb"]}; {r["node_mem_peak_gib"]} / {r["node_mem_total_gib"]}; {r["node_disk_peak_gib"]}; {r["executors_lost_per_run"]}; {r["usd_per_h"]}; {r["usd_per_run"]}; {r["executor_setting"]}; {r["driver"]}', src)
    for k, v in HS["notes"].items(): fact(SEC, f"note: {k}", v, src)
FI = opt("fault_injection")
if FI:
    SEC = "Fault injection (1x data, 4 x n2-standard-2)"; src = "progress/results/fault_injection.json"
    b = FI["base"]; fact(SEC, "undisturbed base run on the same cluster: total s; compute s; task ends; executors removed", f'{b["total_s"]}; {b["compute_s"]}; {b["task_ends"]}; {len(b["executors_removed"])}', src)
    for key in ("executor_kill", "vm_stop"):
        f = FI[key]
        fact(SEC, f'{key} ({f["kind"]}, target {f["target"]}): job finished; fingerprint equal to base; total s; compute s; compute lost vs same-cluster base s; vs E6 1x s', f'{f["job_finished"]}; {f["fingerprint_equal_to_base"]}; {f["total_s"]}; {f["compute_s"]}; {f["compute_lost_vs_same_cluster_base_s"]}; {f["compute_lost_vs_e6_1x_s"]}', src)
        fact(SEC, f"{key}: injection s after job start; pair stage window s; inside pair stage", f'{f["injection_s_after_job_start"]}; {f["pair_stage_window_s_after_job_start"]}; {f["injection_inside_pair_stage"]}', src)
        fact(SEC, f"{key}: task ends; tasks not successful; resubmitted stage attempts; tasks in resubmitted attempts", f'{f["task_ends"]}; {f["tasks_not_successful"]}; {f["resubmitted_stage_attempts"]}; {f["tasks_in_resubmitted_attempts"]}', src)
        fact(SEC, f"{key}: executors removed (id, s after job start, reason)", "; ".join(f'{x["executor"]} @ {x["s_after_job_start"]} s: {x["reason"][:70]}' for x in f["executors_removed"]), src)
        for w in ("hdfs_during_job", "hdfs_after_job"): fact(SEC, f"{key}: {w}", json.dumps(f[w]), src)
        if f["slowest_task_s_by_stage"]: fact(SEC, f"{key}: stages with a task over 40 s (stage: slowest task s)", json.dumps(f["slowest_task_s_by_stage"]), src)
    fact(SEC, "HDFS before injection", json.dumps(FI["hdfs_before_injection"])[:300], src)
    if FI["missed_first_kill_attempt"]: fact(SEC, "first kill attempt (missed, undisturbed): total s", f'{FI["missed_first_kill_attempt"]["total_s"]} ({FI["missed_first_kill_attempt"]["note"]})', src)
    fact(SEC, "cluster deletion check", json.dumps(FI["cluster_deletion"]), src)
    for k, v in FI["notes"].items(): fact(SEC, f"note: {k}", v, src)
PJ = opt("projection")
if PJ:
    SEC = "Projection to 13x data (projeksiyon, ölçüm değil)"; src = "progress/results/projection.json"
    for k, v in PJ["time"].items():
        fact(SEC, f"{k}: measured points (scale: compute s)", "; ".join(f'{p["scale"]}x: {p["compute_mean_s"]}' for p in v["points"]), src)
        fact(SEC, f"{k}: PROJECTED 13x compute hours, linear / power fit; projected $ per run; power exponent", f'{v["projected_13x_h"]["linear"]} / {v["projected_13x_h"]["power"]}; {v.get("projected_13x_usd_per_run")}; {v["power"]["exponent"]}', src)
    for k, v in PJ["resources"].items(): fact(SEC, f"{k}: PROJECTED 13x peak disk GiB (disk in measured runs GiB); projected shuffle GB", f'{v["projected_13x_disk_peak_gib"]} ({v["disk_total_gib"]}); {v["projected_13x_shuffle_gb"]}', src)
    for k, v in PJ["notes"].items(): fact(SEC, f"note: {k}", v, src)
rec = sorted(glob.glob(f"{R}/recall_*.json"))
for f in rec:
    r = J(f)
    for k, v in r.get("recall20", {}).items():
        x = v["recall20"]; fact("Recall@20 (official evaluator, all 1,783,737 test sessions)", f'{r["label"]}: {k} matrix, local-train {r["args"]["pct"]}%: clicks / carts / orders / weighted', f'{x["clicks"]} / {x["carts"]} / {x["orders"]} / {x["total"]}', f"progress/results/{os.path.basename(f)}")
    if "train" in r: fact("Recall@20 (official evaluator, all 1,783,737 test sessions)", f'{r["label"]}: train events / sessions; distinct / raw pairs; total s', f'{r["train"]["events"]:,} / {r["train"]["sessions"]:,}; {r["fingerprint"]["rows"]:,} / {r["fingerprint"]["sum_count"]:,}; {r["timings"].get("total_s")}', f"progress/results/{os.path.basename(f)}")
for f, lab in ((f"{R}/recall/recall_lt100_eval_local.json", "local-train 100% (matrix built on 1x e2-std-8, evaluated on laptop from the cluster top-k)"), (f"{R}/recall/recall_local_p20.json", "local-train 20% (laptop validation run)")):
    if not os.path.exists(f): continue
    r = J(f)
    for k, v in r.get("recall20", {}).items():
        x = v["recall20"]; fact("Recall@20 (official evaluator, all 1,783,737 test sessions)", f"{lab}: {k}: clicks / carts / orders / weighted", f'{x["clicks"]} / {x["carts"]} / {x["orders"]} / {x["total"]}', f"progress/results/recall/{os.path.basename(f)}")
    for k, v in r.get("topk_check", {}).items():
        fact("Recall@20 (official evaluator, all 1,783,737 test sessions)", f"{lab}: {k} top-20 rows / items; downloaded files match cluster fingerprint", f'{v["rows"]:,} / {v["items"]:,}; {v["matches_cluster"]}', f"progress/results/recall/{os.path.basename(f)}")
q = J(f"{EDA}/pilots/c_quality_20pct.json")
for k in ("recall20_covis", "recall20_popularity"):
    if k in q: fact("Recall@20 (official evaluator, all 1,783,737 test sessions)", f"proposal, 20% count matrix: {k}", json.dumps(q[k]), "eda/pilots/c_quality_20pct.json")

def flat(d, pre="", depth=3):
    for k, v in d.items():
        if k in ("by_day", "by_group", "per_refresh", "machine_before", "machine_after", "containers"): continue
        if isinstance(v, dict) and depth > 0: yield from flat(v, f"{pre}{k}.", depth - 1)
        elif isinstance(v, (int, float, str, bool)) and not isinstance(v, str) or (isinstance(v, str) and len(v) < 60 and pre == ""): yield f"{pre}{k}", v
for sec, pat in (("Streaming (progress/streaming/results)", ["h1_equality", "d1_equality", "d1_s20_equality", "crash_d1_s20", "crash_d1_s20_equality", "crash_h1", "refresh_d1_s20", "offline_test", "synth_gap_equality"]),
                 ("Freshness (progress/freshness)", ["n1_batch_check_20pct", "n2_c1_repro_20pct", "n2_static_sliding_20pct", "n3_static_20pct", "n3_daily_20pct", "n4_hourly_20pct", "n4_stream_vs_offline_d1_20pct",
                                                      "i9b_alpha_selection_20pct", "base_counts_20pct", "base_counts_100pct", "full_static_100pct", "full_daily_100pct", "full_hourly_100pct"])):
    base = f"{P}/streaming/results" if sec.startswith("Streaming") else f"{P}/freshness"
    for n in pat:
        if not os.path.exists(f"{base}/{n}.json"): continue
        d = J(f"{base}/{n}.json"); rel = os.path.relpath(f"{base}/{n}.json", os.path.dirname(P))
        for k, v in flat(d): fact(sec, f"{n}: {k}", v, rel)
        if "by_day" in d:
            fact(sec, f"{n}: weighted Recall@20 by test day", json.dumps({k: v["recall20"]["total"] for k, v in d["by_day"].items()}), rel)
sb = f"{P}/streaming/results"
for tag in ("f5", "f5p"):
    if not os.path.exists(f"{sb}/{tag}_summary.json"): continue
    s = J(f"{sb}/{tag}_summary.json")
    if s.get("refresh_timing"): fact("Streaming F5 (medians of 3 runs)", f"{tag}: refresh timing", json.dumps({k: v for k, v in s["refresh_timing"].items() if k != "files"}), f"progress/streaming/results/{tag}_summary.json")
    for c in s["configs"]:
        for k, v in c.items():
            if isinstance(v, dict) and "median" in v: fact("Streaming F5 (medians of 3 runs)", f'{tag}, sample {c["session_mod_lt"]}%, speed {c["speed"]}x: {k} median (min–max)', f'{v["median"]} ({v["min"]}–{v["max"]})', f"progress/streaming/results/{tag}_summary.json")
for s in (20, 100):
    cap = [J(f) for f in sorted(glob.glob(f"{sb}/f5_s{s}_cap_r?.json"))]
    if cap:
        v = [c["capacity_events_per_s"] for c in cap]
        fact("Streaming F5 (medians of 3 runs)", f"capacity runs, sample {s}%: capacity events/s median (min–max); x real peak 549", f"{st.median(v)} ({min(v)}–{max(v)}); {st.median(v) / 549:.2f}x", f"progress/streaming/results/f5_s{s}_cap_r*.json")

os.makedirs(OUT, exist_ok=True)
L = ["# facts.md — rapor için sayılar ve kaynak dosyaları", "", "`progress/scripts/report_outputs.py` tarafından üretildi; her değer yanındaki dosyadan okunur. Süreler saniye; hesap (compute) = toplam − oturum açılışı; ortalama ± örneklem std.", ""]
sec0 = None
for sec, desc, val, src in FACTS:
    if sec != sec0: L += ["", f"## {sec}", "", "| Ne | Değer | Kaynak |", "|---|---|---|"]; sec0 = sec
    L.append(f"| {desc} | {val} | `{src}` |")
open(f"{OUT}/facts.md", "w").write("\n".join(L) + "\n")
json.dump([dict(section=a, what=b, value=c, source=d) for a, b, c, d in FACTS], open(f"{OUT}/facts.json", "w"), indent=1, ensure_ascii=False)
if "--facts-only" in sys.argv: print("facts:", len(FACTS)); sys.exit(0)

T = ["\\begin{table}[t]", "\\caption{Full-data runs (64 partitions, mean $\\pm$ std of 3 runs; spill in GB, peak node RAM in GiB without page cache; CPU: BDW = Intel Broadwell, CLX = Cascade Lake, Rome = AMD Rome)}", "\\label{tab:configs}", "\\centering", "\\footnotesize", "\\setlength{\\tabcolsep}{3pt}",
     "\\begin{tabular}{lrlrrrr}", "\\hline", "Workers & vCPU & CPU & Time (s) & Spill & RAM & \\$/run \\\\", "\\hline"]
tex = lambda n: n.replace("x ", "$\\times$", 1)
SHORT = {"Intel Broadwell": "BDW", "Intel Cascade Lake": "CLX", "Intel Ice Lake": "ICX", "AMD Rome": "Rome"}
for name, v in rows.items():
    T.append(f'{tex(name)} & {v["vcpu"]} & {SHORT.get(v["plat"], v["plat"])} & {mean(v["comp"]):.0f} $\\pm$ {sd(v["comp"]):.0f} & {v["spill"]:.2f} & {v["mem"][0]:.1f} / {v["mem"][1]:.1f} & {v["cost"]:.3f} \\\\')
if lap: T.append(f'Laptop (M2 Pro) & {lap[0]["conf"]["default_parallelism"]} & M2 & {mean(lc):.0f} & {mean([r["eventlog"]["totals"]["disk_spill_gb"] for r in lap]):.1f} & -- & -- \\\\')
T += ["\\hline", "\\end{tabular}", "\\end{table}"]
open(f"{OUT}/tab_configs.tex", "w").write("\n".join(T) + "\n")
T = ["\\begin{table}[t]", "\\caption{Caching the pair matrix for three weighted matrices (full data, 4 workers, mean $\\pm$ std of 3 runs; shuffle and spill in GB, peak node RAM in GiB)}", "\\label{tab:caching}", "\\centering", "\\footnotesize",
     "\\setlength{\\tabcolsep}{3pt}", "\\begin{tabular}{llrrrrr}", "\\hline", "Workers & Cache & Time (s) & Shuffle & Spill & Lost exec. & RAM \\\\", "\\hline"]
for c in cache_rows:
    T.append(f'{"e2-std-2" if "std" in c["tag"] else "e2-highmem-2"} & {c["mode"]} & {mean(c["comp"]):.0f} $\\pm$ {sd(c["comp"]):.0f} & {c["shuffle"]:.1f} & {c["spill"]:.1f} & {" / ".join(map(str, c["lost"]))} & {c["mem"][0]:.1f} / {c["mem"][1]:.1f} \\\\')
T += ["\\hline", "\\end{tabular}", "\\end{table}"]
open(f"{OUT}/tab_caching.tex", "w").write("\n".join(T) + "\n")

if e6:
    T = ["\\begin{table}[t]", "\\caption{Data scaling on Intel Ice Lake nodes (8 vCPU; partitions 64 $\\times$ scale; compute time in s, mean $\\pm$ std of 3 runs, 1$\\times$ rows are single runs; shuffle and spill in GB; peak node RAM in GiB without page cache)}", "\\label{tab:scaling}", "\\centering", "\\footnotesize",
         "\\setlength{\\tabcolsep}{3pt}", "\\begin{tabular}{llrrrrr}", "\\hline", "Setup & Data & Time (s) & Shuffle & Spill & RAM & Lost exec. \\\\", "\\hline"]
    for cfg, lab in (("w4_n2std2", "4$\\times$n2-std-2"), ("single_n2std8", "1$\\times$n2-std-8, default"), ("single_n2std8_tuned", "1$\\times$n2-std-8, tuned")):
        for k in (1, 2, 4):
            if (cfg, k) in e6:
                v = e6[(cfg, k)]; t_ = f'{v["compute_mean_s"]:.0f}' + (f' $\\pm$ {v["compute_std_s"]:.0f}' if v["compute_std_s"] is not None else "")
                T.append(f'{lab} & {k}$\\times$ & {t_} & {v["shuffle_gb"]:.1f} & {v["spill_gb"]:.1f} & {v["mem_peak_gib"]:.1f} / {v["runs"][0]["mem_total_gib"]:.1f} & {" / ".join(map(str, v["executors_lost"]))} \\\\')
            elif cfg == "single_n2std8" and any(x["label"].endswith(f"n2std8_x{k}_r1") for x in E6["failed_runs"]): T.append(f'{lab} & {k}$\\times$ & failed (driver OOM-killed) & -- & -- & -- & -- \\\\')
    T += ["\\hline", "\\end{tabular}", "\\end{table}"]
    open(f"{OUT}/tab_scaling.tex", "w").write("\n".join(T) + "\n")
plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.labelsize": 8, "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 8, "axes.linewidth": 0.6, "pdf.fonttype": 42})
BLUE, ORANGE, GREEN, GREY = "#0072B2", "#D55E00", "#009E73", "#666666"
fig, ax = plt.subplots(1, 3, figsize=(7.0, 2.0), gridspec_kw={"width_ratios": [1, 1.25, 1]}, constrained_layout=True)
W = [2, 3, 4, 5]
ax[0].plot(W, [w / 2 for w in W], ls="--", color=GREY, lw=0.8, label="ideal")
for pct, col, mk in ((100, BLUE, "o"), (25, ORANGE, "s")):
    ws = [w for w in W if (pct, w) in e1]
    ax[0].plot(ws, [mean(e1[(pct, 2)]) / mean(e1[(pct, w)]) for w in ws], color=col, marker=mk, ms=3.5, lw=1.1, label=f"{pct}% data")
ax[0].set_xlabel("Workers (e2-standard-2)"); ax[0].set_ylabel("Speed-up vs. 2 workers"); ax[0].set_xticks(W); ax[0].legend(frameon=False, loc="upper left", handlelength=1.6, borderpad=0.1, fontsize=7)
ax[0].text(0.97, 0.05, "(a)", transform=ax[0].transAxes, ha="right")
bars = ([("Laptop M2 Pro (10)", lc, GREY)] if lap else []) + [(f'{n.replace("x ", "×", 1).replace("standard", "std").replace(", 1 exec/worker", "*")} ({rows[n]["vcpu"]}{"" if rows[n]["plat"] == "Intel Broadwell" else ", " + SHORT.get(rows[n]["plat"], rows[n]["plat"])})', rows[n]["comp"], BLUE)
        for n in ("1x e2-std-8", "2x e2-std-4", "4x e2-std-2", "4x e2-std-2, 1 exec/worker", "4x e2-highmem-2", "4x n2-std-2", "5x e2-std-2") if n in rows]
y = list(range(len(bars)))[::-1]
ax[1].barh(y, [mean(b[1]) for b in bars], xerr=[sd(b[1]) for b in bars], color=[b[2] for b in bars], height=0.62, error_kw={"lw": 0.7, "capsize": 1.5})
ax[1].set_yticks(y); ax[1].set_yticklabels([b[0] for b in bars], fontsize=7); ax[1].set_xlabel("Compute time, full data (s)"); ax[1].text(0.97, 0.05, "(b)", transform=ax[1].transAxes, ha="right")
pts = [(e3[k][0], e3[k][1]) for k in ("16", "64", "200", "512") if k in e3]
ax[2].errorbar([p[0] for p in pts], [mean(p[1]) for p in pts], yerr=[sd(p[1]) for p in pts], color=BLUE, marker="o", ms=3.5, lw=1.1, capsize=1.5, label="AQE off")
if "200 start, AQE on" in e3:
    v = e3["200 start, AQE on"][1]; ax[2].errorbar([200], [mean(v)], yerr=[sd(v)], color=ORANGE, marker="D", ms=4, lw=0, elinewidth=0.8, capsize=1.5, label="AQE on (start 200)")
ax[2].set_xscale("log"); ax[2].set_xticks([16, 64, 200, 512]); ax[2].set_xticklabels(["16", "64", "200", "512"]); ax[2].minorticks_off()
ax[2].set_xlabel("Shuffle partitions"); ax[2].set_ylabel("Compute time (s)"); ax[2].legend(frameon=False, loc="upper right", handlelength=1.2, borderpad=0.1, fontsize=7); ax[2].set_ylim(700, None); ax[2].text(0.03, 0.05, "(c)", ha="left") if False else ax[2].text(0.97, 0.05, "(c)", transform=ax[2].transAxes, ha="right")
for a in ax:
    a.spines["top"].set_visible(False); a.spines["right"].set_visible(False); a.tick_params(width=0.6, length=2.5)
fig.savefig(f"{OUT}/fig_results.pdf"); fig.savefig(f"{OUT}/fig_results.png", dpi=200)
if e6:
    fig, ax = plt.subplots(figsize=(3.4, 2.1), constrained_layout=True)
    for cfg, lab, col, mk in (("w4_n2std2", "4×n2-std-2", BLUE, "o"), ("single_n2std8", "1×n2-std-8, default", ORANGE, "s"), ("single_n2std8_tuned", "1×n2-std-8, tuned", GREEN, "D")):
        ks = [k for k in (1, 2, 4) if (cfg, k) in e6]
        ax.errorbar(ks, [e6[(cfg, k)]["compute_mean_s"] for k in ks], yerr=[e6[(cfg, k)]["compute_std_s"] or 0 for k in ks], color=col, marker=mk, ms=3.5, lw=1.1, capsize=1.5, label=lab)
    b = e6[("w4_n2std2", 1)]["compute_mean_s"]; ax.plot([1, 2, 4], [b, 2 * b, 4 * b], ls="--", color=GREY, lw=0.8, label="linear from 1× (cluster)")
    ax.set_xticks([1, 2, 4]); ax.set_xticklabels(["1×", "2×", "4×"]); ax.set_xlabel("Data size (× full train)"); ax.set_ylabel("Compute time (s)"); ax.set_ylim(0, None); ax.legend(frameon=False, fontsize=7, loc="upper left")
    ax.spines["top"].set_visible(False); ax.spines["right"].set_visible(False); ax.tick_params(width=0.6, length=2.5)
    fig.savefig(f"{OUT}/fig_scaling.pdf"); fig.savefig(f"{OUT}/fig_scaling.png", dpi=200)
print("facts:", len(FACTS), "| rows:", list(rows), "| cache rows:", [(c["tag"], c["mode"]) for c in cache_rows])
