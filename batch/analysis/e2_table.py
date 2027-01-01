import json, sys, glob, os, statistics as st, time
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
CFG = [("E2 — makine tipi (master e2-standard-2 + 4 worker)", [("4 × e2-standard-2 (E1)", "e1_w4_e2std2", "otto-w4"), ("4 × e2-highmem-2", "e2_w4_e2hm2", "otto-hm4"), ("4 × n2-standard-2", "e2_w4_n2std2", "otto-n2x4")]),
       ("E2b — dikey / yatay (8 worker vCPU)", [("4 × e2-standard-2 (E1)", "e1_w4_e2std2", "otto-w4"), ("2 × e2-standard-4", "e2b_w2_e2std4", "otto-e4x2"), ("1 × e2-standard-8 (tek node)", "e2b_single_e2std8", "otto-s8")])]
L = json.load(open(rp("cluster_ledger.json"))); now = time.time(); spent = sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in L)
ms = lambda v: f"{st.mean(v):.0f} ± {st.stdev(v):.0f}" if len(v) > 1 else f"{v[0]:.0f}"
out = ["# E2 / E2b (64 partition, AQE kapalı, tek matris: sayım + yazım + top-20)\n",
       "Tüm değerler `results/batch/*/*.json` dosyalarından üretildi (`batch/analysis/e2_table.py`). Hesap s = toplam − oturum açılışı (ana ölçü); speed-up hesap süresi üzerinden, 4 × e2-standard-2'ye göre. Ortalama ± örneklem std. Node tepe bellek = MemTotal − MemAvailable (geri alınabilir page cache hariç). Maliyet = gönderimden bitişe süre × cluster saatlik ücreti (VM + Dataproc; disk ve depolama hariç).\n"]
for title, cfgs in CFG:
    for pct in (25, 100):
        out += [f"## {title}, %{pct}\n", "| Yapı | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Node tepe bellek GiB | Node tepe disk GiB | $/saat | Koşu maliyeti $ |", "|" + "---|" * 16]
        base = None
        for name, pre, cl in cfgs:
            rs = [r for r in (json.load(open(f)) for f in sorted(rglob(f"{pre}_p{pct}_r*.json"))) if "eventlog" in r]
            if not rs: out.append(f"| {name} | 0 |" + " – |" * 14); continue
            comp = [r["timings"]["total_s"] - r["timings"]["session_s"] for r in rs]; base = base or st.mean(comp); e = [r["eventlog"] for r in rs]
            exs = sorted({f'{len(x["executors"])} × {max(v["cores"] for v in x["executors"].values())}, {r["conf"]["spark.executor.memory"]}' for x, r in zip(e, rs)})
            rss = max(max(v.get("ProcessTreeJVMRSSMemory", 0) for k, v in x["executor_peak_gib"].items() if k != "driver") for x in e)
            nodes = [(k, v) for r in rs for k, v in r.get("node_usage", {}).items()]; wk = [v for k, v in nodes if "-w-" in k] or [v for k, v in nodes]
            rate = next((l["usd_per_h"] for l in L if l["name"] == cl), None)
            out.append(f'| {name} | {len(rs)} | {ms(comp)} | {ms([r["timings"]["total_s"] for r in rs])} | {ms([r["timings"]["matrix_write_s"] for r in rs])} | {ms([r["timings"]["topk_count_s"] for r in rs])} | {ms([r["executor_warmup_target_s"] for r in rs])} | {base / st.mean(comp):.2f}× | {"; ".join(exs)} | '
                       f'{st.mean([x["totals"]["shuffle_write_gb"] for x in e]):.2f} | {st.mean([x["totals"]["disk_spill_gb"] for x in e]):.2f} | {rss:.2f} | '
                       f'{max(v["mem_used_peak_gib"] for v in wk):.2f} / {wk[0]["mem_total_gib"]} | {max(v["disk_used_peak_gib"] for v in wk):.1f} / {wk[0]["disk_total_gib"]} | {rate:.3f} | {st.mean([r["submit_wall_s"] for r in rs]) * rate / 3600:.3f} |')
        out.append("")
out += ["## Cluster'lar ve harcama\n", "| Cluster | Worker | Tip | $/saat | Açık kalma (dk) | Maliyet $ | Silindi mi |", "|---|---|---|---|---|---|---|"]
for e in L:
    d = ((e.get("deleted") or now) - e["created"]) / 60
    out.append(f'| {e["name"]} | {e["workers"]} | {e["worker_type"]} | {e["usd_per_h"]:.3f} | {d:.1f} | {e["usd_per_h"] * d / 60:.2f} | {"evet" if e.get("deleted") else "HAYIR (açık)"} |')
out.append(f"\nToplam (VM + Dataproc ücreti, disk ve depolama hariç): **{spent:.2f} $**")
open(lp("summary_e2.md"), "w").write("\n".join(out) + "\n"); print("\n".join(out))
