import json, sys, glob, os, re, statistics as st, time
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
rows = {}
for f in sorted(rglob("e1_w*_e2std2_p*_r*.json")):
    m = re.search(r"e1_w(\d+)_e2std2_p(\d+)_r(\d+)\.json$", f); r = json.load(open(f))
    if "eventlog" not in r: continue
    rows.setdefault((int(m.group(2)), int(m.group(1))), []).append(r)
L = json.load(open(rp("cluster_ledger.json"))) if os.path.exists(rp("cluster_ledger.json")) else []
now = time.time(); spent = sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in L)
ms = lambda v: f"{st.mean(v):.0f} ± {st.stdev(v):.0f}" if len(v) > 1 else f"{v[0]:.0f}"
out = ["# E1 — worker sayısı (master e2-standard-2 + N × e2-standard-2, 64 partition, AQE kapalı, tek matris: sayım + yazım + top-20)\n",
       "Tüm değerler `results/batch/e1/e1_*.json` dosyalarından üretildi (`batch/analysis/e1_table.py`). Hesap s = toplam − oturum açılışı (ana ölçü; speed-up bunun üzerinden). Executor ısınma s = oturum bitişinden, aynı anda çalışan executor sayısının koşudaki en yüksek değere ilk ulaştığı ana kadar (event log). Worker tepe bellek = MemTotal − MemAvailable (geri alınabilir page cache hariç). Saniye, ortalama ± örneklem std. Maliyet = koşunun gönderimden bitişe süresi × cluster saatlik ücreti (VM + Dataproc; disk ve depolama hariç).\n"]
for pct in sorted({k[0] for k in rows}):
    base = None
    out += [f"## %{pct}\n", "| Worker | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Executor ısınma s | Speed-up | Executor (sayı × çekirdek, bellek) | Shuffle write GB | Disk spill GB | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |", "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for (p, n), rs in sorted(rows.items()):
        if p != pct: continue
        tot = [r["timings"]["total_s"] for r in rs]; comp = [r["timings"]["total_s"] - r["timings"]["session_s"] for r in rs]; mean = st.mean(comp); base = base or mean
        e = [r["eventlog"] for r in rs]; ex = [{k: v for k, v in x["executors"].items()} for x in e]
        exs = sorted({f'{len(x)} × {max(v["cores"] for v in x.values())}, {r["conf"]["spark.executor.memory"]}' for x, r in zip(ex, rs)})
        rss = max(max(v.get("ProcessTreeJVMRSSMemory", 0) for k, v in x["executor_peak_gib"].items() if k != "driver") for x in e)
        wk = [v for r in rs for k, v in r.get("node_usage", {}).items() if "-w-" in k]
        rate = next((l["usd_per_h"] for l in L if l.get("workers") == n), None)
        cost = f'{st.mean([r["submit_wall_s"] for r in rs]) * rate / 3600:.3f}' if rate else "?"
        out.append(f'| {n} | {len(rs)} | {ms(comp)} | {ms(tot)} | {ms([r["timings"]["matrix_write_s"] for r in rs])} | {ms([r["timings"]["topk_count_s"] for r in rs])} | {ms([r["executor_warmup_target_s"] for r in rs])} | {base / mean:.2f}× | {"; ".join(exs)} | '
                   f'{st.mean([x["totals"]["shuffle_write_gb"] for x in e]):.2f} | {st.mean([x["totals"]["disk_spill_gb"] for x in e]):.2f} | {rss:.2f} | '
                   f'{max(v["mem_used_peak_gib"] for v in wk):.2f} / {wk[0]["mem_total_gib"]} | {max(v["disk_used_peak_gib"] for v in wk):.1f} / {wk[0]["disk_total_gib"]} | {cost} |')
    out.append("")
out += ["## Cluster'lar ve harcama\n", "| Cluster | Worker | $/saat | Açık kalma (dk) | Maliyet $ | Silindi mi |", "|---|---|---|---|---|---|"]
for e in L:
    d = ((e.get("deleted") or now) - e["created"]) / 60
    out.append(f'| {e["name"]} | {e["workers"]} | {e["usd_per_h"]:.3f} | {d:.1f} | {e["usd_per_h"] * d / 60:.2f} | {"evet" if e.get("deleted") else "HAYIR (açık)"} |')
out.append(f"\nToplam (VM + Dataproc ücreti, disk ve depolama hariç): **{spent:.2f} $**")
open(lp("summary.md"), "w").write("\n".join(out) + "\n"); print("\n".join(out))
