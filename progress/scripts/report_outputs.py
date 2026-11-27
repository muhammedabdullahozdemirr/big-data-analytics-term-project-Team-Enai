import json, glob, os, statistics as st, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__)); P = os.path.dirname(HERE); R = f"{P}/results"; OUT = f"{P}/report"; EDA = f"{os.path.dirname(P)}/eda"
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
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: compute s (mean ± std, n={len(rs)})", ms(c), src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: total s", ms(rows[name]["total"]), src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: disk spill GB / shuffle write GB", f'{rows[name]["spill"]:.2f} / {rows[name]["shuffle"]:.2f}', src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: peak worker RAM GiB / total; executor peak RSS GiB", f"{mem[0]} / {mem[1]}; {rows[name]['rss']:.2f}", src)
    fact("Cloud: full data (64 partitions, AQE off)", f"{name}: executors; warm-up s; $/run", f'{"; ".join(rows[name]["execs"])}; {ms(rows[name]["warm"])}; {rows[name]["cost"]:.3f}', src)
lap = runs("lref_p100", f"{R}/local")
if lap:
    lc = [comp(r) for r in lap]
    fact("Laptop reference (M2 Pro, local[*], Spark 4.2.0)", "compute s per run / mean", f'{", ".join(f"{x:.1f}" for x in lc)} / {mean(lc):.1f} ± {sd(lc):.1f}', "progress/results/local/lref_p100_r*.json")
    fact("Laptop reference (M2 Pro, local[*], Spark 4.2.0)", "total s per run; disk spill GB; process RSS peak GiB; cores", f'{[r["timings"]["total_s"] for r in lap]}; {[r["eventlog"]["totals"]["disk_spill_gb"] for r in lap]}; {[r["process_tree_rss_peak_gib"] for r in lap]}; {lap[0]["conf"]["default_parallelism"]}', "progress/results/local/lref_p100_r*.json")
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
cnt = {p: len(glob.glob(f"{R}/{p}_*_r?.json")) for p in ("e1", "e2", "e2b", "e3", "e5", "e5b", "e1b")}
fact("Cost and run counts", "benchmark runs per experiment / total (smoke and recall runs not counted)", f"{cnt} / {sum(cnt.values())}", "progress/results/e*_r?.json")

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

T = ["\\begin{table}[t]", "\\caption{Full-data runs (64 partitions, mean $\\pm$ std of 3 runs; spill in GB, peak node RAM in GiB)}", "\\label{tab:configs}", "\\centering", "\\footnotesize", "\\setlength{\\tabcolsep}{3pt}",
     "\\begin{tabular}{lrrrrr}", "\\hline", "Workers & vCPU & Time (s) & Spill & RAM & \\$/run \\\\", "\\hline"]
tex = lambda n: n.replace("x ", "$\\times$", 1)
for name, v in rows.items():
    T.append(f'{tex(name)} & {v["vcpu"]} & {mean(v["comp"]):.0f} $\\pm$ {sd(v["comp"]):.0f} & {v["spill"]:.2f} & {v["mem"][0]:.1f} / {v["mem"][1]:.1f} & {v["cost"]:.3f} \\\\')
if lap: T.append(f'Laptop (M2 Pro) & {lap[0]["conf"]["default_parallelism"]} & {mean(lc):.0f} & {mean([r["eventlog"]["totals"]["disk_spill_gb"] for r in lap]):.1f} & -- & -- \\\\')
T += ["\\hline", "\\end{tabular}", "\\end{table}"]
open(f"{OUT}/tab_configs.tex", "w").write("\n".join(T) + "\n")
T = ["\\begin{table}[t]", "\\caption{Caching the pair matrix for three weighted matrices (full data, 4 workers, mean $\\pm$ std of 3 runs; shuffle and spill in GB, peak node RAM in GiB)}", "\\label{tab:caching}", "\\centering", "\\footnotesize",
     "\\setlength{\\tabcolsep}{3pt}", "\\begin{tabular}{llrrrrr}", "\\hline", "Workers & Cache & Time (s) & Shuffle & Spill & Lost exec. & RAM \\\\", "\\hline"]
for c in cache_rows:
    T.append(f'{"e2-std-2" if "std" in c["tag"] else "e2-highmem-2"} & {c["mode"]} & {mean(c["comp"]):.0f} $\\pm$ {sd(c["comp"]):.0f} & {c["shuffle"]:.1f} & {c["spill"]:.1f} & {" / ".join(map(str, c["lost"]))} & {c["mem"][0]:.1f} / {c["mem"][1]:.1f} \\\\')
T += ["\\hline", "\\end{tabular}", "\\end{table}"]
open(f"{OUT}/tab_caching.tex", "w").write("\n".join(T) + "\n")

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
bars = ([("Laptop M2 Pro (10)", lc, GREY)] if lap else []) + [(f'{n.replace("x ", "×", 1).replace("standard", "std").replace(", 1 exec/worker", "*")} ({rows[n]["vcpu"]})', rows[n]["comp"], BLUE)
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
print("facts:", len(FACTS), "| rows:", list(rows), "| cache rows:", [(c["tag"], c["mode"]) for c in cache_rows])
