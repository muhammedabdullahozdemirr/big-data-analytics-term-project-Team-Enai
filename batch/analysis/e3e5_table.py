import json, sys, glob, os, statistics as st, time
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath
L = json.load(open(rp("cluster_ledger.json"))); now = time.time(); RATE = 0.4351
CHK = json.load(open(rp("e3e5_executor_check.json"))) if os.path.exists(rp("e3e5_executor_check.json")) else {}
lost = lambda rs: " / ".join(str(CHK.get(r["label"], {}).get("executors_lost_container_killed", 0)) for r in rs)
ms = lambda v: (f"{st.mean(v):.0f} ± {st.stdev(v):.0f}" if len(v) > 1 else f"{v[0]:.0f}") if v else "–"
def load(pre): return [r for r in (json.load(open(f)) for f in sorted(rglob(f"{pre}_r?.json"))) if "eventlog" in r]
comp = lambda r: r["timings"]["total_s"] - r["timings"]["session_s"]
def node(rs, key):
    wk = [v for r in rs for k, v in r.get("node_usage", {}).items() if "-w-" in k]
    return f'{max(v[key + "_used_peak_gib"] for v in wk):.1f} / {wk[0][key + "_total_gib"]}' if wk else "–"
rss = lambda rs: max(max(v.get("ProcessTreeJVMRSSMemory", 0) for k, v in r["eventlog"]["executor_peak_gib"].items() if k != "driver") for r in rs)
out = ["# E3 — partition sayısı ve AQE (master e2-standard-2 + 4 × e2-standard-2, %100, tek matris)\n",
       "Tüm değerler `results/batch/*/*.json` dosyalarından (`batch/analysis/e3e5_table.py`). Hesap s = toplam − oturum açılışı; ortalama ± örneklem std. Task sayısı = tüm stage'lerdeki task toplamı. Partition başına shuffle = en çok shuffle okuyan stage'in okuduğu bayt / o stage'in task sayısı. En yavaş/medyan = en çok task süresi harcayan stage'de. 64 partition satırı E1'den. Kaybedilen executor = YARN'ın container'ını öldürdüğü executor sayısı (çıkış kodu 143/137); Isınma = oturum bitişinden, aynı anda çalışan executor sayısının koşudaki en yüksek değere ilk ulaştığı ana kadar.\n",
       "| Ayar | Tekrar | Hesap s | Toplam s | Matris s | Top-20 s | Isınma s | Kaybedilen executor (tekrar başına) | Task sayısı | Reducer task | Partition başına shuffle MB | En yavaş / medyan task | Shuffle write GB | Bellek spill GB | Disk spill GB | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |", "|" + "---|" * 19]
for name, pre in [("16, AQE kapalı", "e3_w4_e2std2_p100_sp16_aqeoff"), ("64, AQE kapalı (E1)", "e1_w4_e2std2_p100"), ("200, AQE kapalı", "e3_w4_e2std2_p100_sp200_aqeoff"),
                  ("512, AQE kapalı", "e3_w4_e2std2_p100_sp512_aqeoff"), ("200 başlangıç, AQE açık", "e3_w4_e2std2_p100_sp200_aqeon")]:
    rs = load(pre)
    if not rs: out.append(f"| {name} | 0 |" + " – |" * 17); continue
    red = [max(r["eventlog"]["stages"].values(), key=lambda s: s["shuffle_read_bytes"]) for r in rs]; t = [r["eventlog"]["totals"] for r in rs]
    out.append(f'| {name} | {len(rs)} | {ms([comp(r) for r in rs])} | {ms([r["timings"]["total_s"] for r in rs])} | {ms([r["timings"]["matrix_write_s"] for r in rs])} | {ms([r["timings"]["topk_count_s"] for r in rs])} | {ms([r["executor_warmup_target_s"] for r in rs])} | {lost(rs)} | '
               f'{st.mean([sum(s["tasks"] for s in r["eventlog"]["stages"].values()) for r in rs]):.0f} | {st.mean([s["tasks"] for s in red]):.0f} | {st.mean([s["shuffle_read_bytes"] / s["tasks"] / 1e6 for s in red]):.1f} | '
               f'{st.mean([x["heaviest_stage_max_over_median"] for x in t]):.2f} | {st.mean([x["shuffle_write_gb"] for x in t]):.2f} | {st.mean([x["memory_spill_gb"] for x in t]):.1f} | {st.mean([x["disk_spill_gb"] for x in t]):.2f} | '
               f'{rss(rs):.2f} | {node(rs, "mem")} | {node(rs, "disk")} | {st.mean([r["submit_wall_s"] for r in rs]) * RATE / 3600:.3f} |')
out += ["", "# E5 — caching (aynı cluster yapısı, %100, üç matris + sayım top-20, 64 partition, AQE kapalı)\n",
        "Cache yok: matris her eylemde yeniden hesaplanır. Bellek: `persist(MEMORY_AND_DISK)`. Parquet: matris HDFS'e yazılıp geri okunur. Cache tepe bellek/disk ve bellekten atılan blok sayısı event log'daki blok güncellemelerinden.\n",
        "| Cache | Tekrar | Hesap s | Toplam s | Matris (+parmak izi) s | Top-20 toplam s (4 matris) | Isınma s | Kaybedilen executor (tekrar başına) | Shuffle write GB | Bellek spill GB | Disk spill GB | Cache tepe bellek GB | Cache tepe disk GB | Diskte blok (tepe) / toplam | Bellekten atılan blok | Executor tepe RSS GiB | Worker tepe bellek GiB | Worker tepe disk GiB | Koşu maliyeti $ |", "|" + "---|" * 19]
for name, c in [("yok", "none"), ("bellek", "memory"), ("parquet", "parquet")]:
    rs = load(f"e5_w4_e2std2_p100_{c}")
    if not rs: out.append(f"| {name} | 0 |" + " – |" * 17); continue
    t = [r["eventlog"]["totals"] for r in rs]; T = [r["timings"] for r in rs]; ca = [r["eventlog"].get("cache", {}) for r in rs]
    cm = lambda k, d=1e9: f'{st.mean([x.get(k, 0) for x in ca]) / d:.2f}' if c == "memory" else "–"
    out.append(f'| {name} | {len(rs)} | {ms([comp(r) for r in rs])} | {ms([x["total_s"] for x in T])} | {ms([x.get("matrix_write_s", 0) + x.get("fingerprint_s", 0) + x.get("matrix_fingerprint_s", 0) for x in T])} | '
               f'{ms([sum(v for k, v in x.items() if k.startswith("topk_")) for x in T])} | {ms([r["executor_warmup_target_s"] for r in rs])} | {lost(rs)} | {st.mean([x["shuffle_write_gb"] for x in t]):.2f} | {st.mean([x["memory_spill_gb"] for x in t]):.1f} | {st.mean([x["disk_spill_gb"] for x in t]):.2f} | '
               f'{cm("peak_memory_bytes")} | {cm("peak_disk_bytes")} | ' + (f'{max(x.get("peak_blocks_on_disk", 0) for x in ca)} / {max(x.get("peak_blocks", 0) for x in ca)}' if c == "memory" else "–") + f' | {cm("evicted_from_memory", 1) if c == "memory" else "–"} | '
               f'{rss(rs):.2f} | {node(rs, "mem")} | {node(rs, "disk")} | {st.mean([r["submit_wall_s"] for r in rs]) * RATE / 3600:.3f} |')
out += ["", "## Cluster'lar ve harcama\n", "| Cluster | Worker | Tip | $/saat | Açık kalma (dk) | Maliyet $ | Silindi mi |", "|---|---|---|---|---|---|---|"]
for e in L:
    d = ((e.get("deleted") or now) - e["created"]) / 60
    out.append(f'| {e["name"]} | {e["workers"]} | {e["worker_type"]} | {e["usd_per_h"]:.3f} | {d:.1f} | {e["usd_per_h"] * d / 60:.2f} | {"evet" if e.get("deleted") else "HAYIR (açık)"} |')
out.append(f'\nToplam (VM + Dataproc ücreti, disk ve depolama hariç): **{sum(e["usd_per_h"] * ((e.get("deleted") or now) - e["created"]) / 3600 for e in L):.2f} $**')
open(lp("summary_e3e5.md"), "w").write("\n".join(out) + "\n"); print("\n".join(out))
