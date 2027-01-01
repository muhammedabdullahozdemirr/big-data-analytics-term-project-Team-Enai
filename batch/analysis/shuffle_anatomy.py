import glob, json, statistics as st, sys
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath

GROUPS = {"e1_w4_e2std2_1x": ("e1_w4_e2std2_p100_r?", "E1: 4 x e2-standard-2, 2 executors per worker, count matrix, cache parquet"),
          "e5_w4_e2std2_cache_none": ("e5_w4_e2std2_p100_none_r?", "E5: 4 x e2-standard-2, four matrices, no cache (every top-20 recomputes the pairs)"),
          "e5_w4_e2std2_cache_memory": ("e5_w4_e2std2_p100_memory_r?", "E5: 4 x e2-standard-2, four matrices, matrix cached in memory"),
          "e5_w4_e2std2_cache_parquet": ("e5_w4_e2std2_p100_parquet_r?", "E5: 4 x e2-standard-2, four matrices, matrix written to Parquet and read back"),
          "i2_w4_n2std2_1x_unpacked": ("i2_w4_n2std2_x1_packoff_r?", "I2: 4 x n2-standard-2, 1x data, pair key as two ints"),
          "i2_w4_n2std2_1x_packed": ("i2_w4_n2std2_x1_packon_r?", "I2: 4 x n2-standard-2, 1x data, pair key packed into one int64"),
          "i2_w4_n2std2_4x_unpacked": ("i2_w4_n2std2_x4_packoff_r?", "I2: 4 x n2-standard-2, 4x data, pair key as two ints"),
          "i2_w4_n2std2_4x_packed": ("i2_w4_n2std2_x4_packon_r?", "I2: 4 x n2-standard-2, 4x data, pair key packed into one int64")}
ROLE = {"session": "session grouping: read events, shuffle by session", "pairs": "pair generation + local pre-aggregation (map side), shuffle by pair key",
        "final": "final aggregation + write/collect", "final_topk": "final aggregation, then shuffle by item for top-20 (matrix recomputed)",
        "topk_map": "top-20: read matrix, shuffle by item", "topk_rank": "top-20: rank per item + write", "other": "other (file listing, fingerprint, small collect)"}


def records(path):
    out = {}
    for line in open(path):
        if '"SparkListenerTaskEnd"' not in line: continue
        e = json.loads(line)
        if e["Task End Reason"]["Reason"] != "Success": continue
        m = e.get("Task Metrics") or {}; s = out.setdefault(str(e["Stage ID"]), {"shuffle_records_written": 0, "shuffle_records_read": 0, "input_records": 0, "output_records": 0})
        s["shuffle_records_written"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Records Written", 0); s["shuffle_records_read"] += m.get("Shuffle Read Metrics", {}).get("Total Records Read", 0)
        s["input_records"] += m.get("Input Metrics", {}).get("Records Read", 0); s["output_records"] += m.get("Output Metrics", {}).get("Records Written", 0)
    return out


def one(d):
    ev = d["eventlog"]; rec = records(evpath(ev["path"])); rows = []; cache = d["args"]["cache"]
    big = lambda s: max(s["shuffle_write_bytes"], s["shuffle_read_bytes"]) > 2e8
    phases = [k for k in d["timings"] if k.startswith(("matrix_", "topk_"))]; heavy = [j for j, job in sorted(ev["jobs"].items(), key=lambda x: int(x[0])) if any(big(ev["stages"][str(s)]) for s in job["stages"] if str(s) in ev["stages"])]
    assert len(phases) == len(heavy), (d["label"], phases, heavy)
    for j, job in sorted(ev["jobs"].items(), key=lambda x: int(x[0])):
        phase = phases[heavy.index(j)] if j in heavy else None; seen_pairs = False
        for sid in sorted(job["stages"]):
            if str(sid) not in ev["stages"]: continue
            s = ev["stages"][str(sid)]; inp, sr, sw = s["input_bytes"] > 1e6, s["shuffle_read_bytes"] > 1e6, s["shuffle_write_bytes"] > 1e6
            if phase is None or not big(s): role = "other"
            elif phase.startswith("matrix_") or cache == "none":
                if sw and not sr: role = "session"
                elif sr and sw and not seen_pairs: role = "pairs"; seen_pairs = True
                elif sr and sw: role = "final_topk"
                else: role = "final" if phase.startswith("matrix_") else "topk_rank"
            else: role = "topk_map" if sw else "topk_rank"
            rows.append(dict({"job": int(j), "phase": phase, "stage_id": int(sid), "role": role, "tasks": s["tasks"], "wall_s": s["wall_s"], "task_sum_s": s["task_sum_s"], "shuffle_write_gb": s["shuffle_write_bytes"] / 1e9,
                              "shuffle_read_gb": s["shuffle_read_bytes"] / 1e9, "input_gb": s["input_bytes"] / 1e9, "memory_spill_gb": s["memory_spill_bytes"] / 1e9, "disk_spill_gb": s["disk_spill_bytes"] / 1e9, "gc_s": s["gc_ms"] / 1000},
                             **rec.get(str(sid), {})))
    return rows


out = {"notes": {"source": "run JSONs under results/ (stage totals from the Spark event log) and the event logs under results/eventlogs (record counts, successful tasks only)",
                 "roles": ROLE, "role_rule": "phase = the timers of covis_job.py (matrix_*, topk_*) matched in order to the jobs that move more than 0.2 GB of shuffle; inside the matrix phase, and inside every top-20 phase when the cache is 'none', a stage with shuffle write only is session grouping, the first stage with shuffle read and write is pair generation, a later one is the final aggregation feeding top-20, and a stage with shuffle read only is the final aggregation (matrix) or the ranking (top-20); with a cache, a top-20 stage that writes shuffle is the map side (shuffle_read_gb > 0 there means part of the matrix was rebuilt from shuffle files), the other is the ranking", "values": "stages are summed per (phase, role) inside a run, then averaged over the runs of the group; same_stage_layout_in_all_runs = false means the runs did not have the same stages (stages_per_run shows the counts)", "small_stages": "stages moving under 0.2 GB of shuffle are summed into one 'other' row per group",
                 "pair_stage_ratio": "shuffle records written by the pair stage / raw pairs (fingerprint sum_count) = rows left after the local pre-aggregation"}, "groups": {}}
for g, (pat, desc) in GROUPS.items():
    ds = [json.load(open(f)) for f in sorted(rglob(f"{pat}.json"))]; per = [one(d) for d in ds]
    same = len({tuple((r["stage_id"], r["role"]) for r in p) for p in per}) == 1
    NUM = ("wall_s", "task_sum_s", "shuffle_write_gb", "shuffle_read_gb", "input_gb", "memory_spill_gb", "disk_spill_gb", "gc_s", "shuffle_records_written", "shuffle_records_read", "input_records", "output_records")
    keys = []; agg = []
    for rows in per:
        a = {}
        for r in rows:
            k = (r["phase"], r["role"]) if r["role"] != "other" else (None, "other")
            if k not in keys: keys.append(k)
            x = a.setdefault(k, dict({n: 0 for n in NUM}, stages=0, tasks=0, stage_ids=[])); x["stages"] += 1; x["tasks"] += r["tasks"]; x["stage_ids"].append(r["stage_id"])
            for n in NUM: x[n] += r.get(n, 0)
        agg.append(a)
    stages = []; oth = None
    for k in keys:
        v = [a.get(k) for a in agg]; z = dict({n: 0 for n in NUM}, stages=0, tasks=0, stage_ids=[])
        m = {"phase": k[0], "role": k[1], "stages_per_run": [(x or z)["stages"] for x in v], "tasks_per_run": [(x or z)["tasks"] for x in v], "stage_ids_first_run": (v[0] or z)["stage_ids"], "wall_runs_s": [round((x or z)["wall_s"], 2) for x in v]}
        for n in NUM: m[n] = round(st.mean((x or z)[n] for x in v), 3) if n.endswith(("_s", "_gb")) else round(st.mean((x or z)[n] for x in v))
        if k[1] == "other": oth = {"role": "other", "stages_per_run": m["stages_per_run"], "wall_s": m["wall_s"], "task_sum_s": m["task_sum_s"]}
        else: stages.append(m)
    raw = ds[0]["fingerprint"]["sum_count"]; distinct = ds[0]["fingerprint"]["rows"]; ps = [s for s in stages if s["role"] == "pairs"]
    out["groups"][g] = {"description": desc, "runs": [d["label"] for d in ds], "executor": f'{ds[0]["conf"]["spark.executor.memory"]} x {ds[0]["conf"]["spark.executor.cores"]} core', "shuffle_partitions": ds[0]["args"]["shuffle_partitions"],
                        "compute_mean_s": round(st.mean(d["timings"]["total_s"] - d["timings"]["session_s"] for d in ds), 1), "raw_pairs": raw, "distinct_pairs": distinct,
                        "totals": {k: round(st.mean(d["eventlog"]["totals"][k] for d in ds), 3) for k in ("shuffle_write_gb", "memory_spill_gb", "disk_spill_gb", "task_time_s", "gc_s")},
                        "first_pair_stage": {"shuffle_records_written": ps[0]["shuffle_records_written"], "records_per_raw_pair": round(ps[0]["shuffle_records_written"] / raw, 4), "shuffle_write_gb": ps[0]["shuffle_write_gb"],
                                             "bytes_per_record": round(ps[0]["shuffle_write_gb"] * 1e9 / ps[0]["shuffle_records_written"], 2)} if ps else None,
                        "pair_stage_rows": len(ps), "same_stage_layout_in_all_runs": same, "stages": stages, "other_stages": oth}
json.dump(out, open(rp("shuffle_anatomy.json"), "w"), indent=1)
for g, v in out["groups"].items():
    print("\n" + g, v["compute_mean_s"], v["totals"], v["first_pair_stage"], "same layout", v["same_stage_layout_in_all_runs"])
    for s in v["stages"]: print(f'  {str(s["phase"])[:20]:20} n{str(s["stages_per_run"]):10} {s["role"][:38]:38} wall {s["wall_s"]:7.1f} sw {s["shuffle_write_gb"]:6.2f} sr {s["shuffle_read_gb"]:6.2f} dspill {s["disk_spill_gb"]:5.2f} mspill {s["memory_spill_gb"]:6.1f} recW {s.get("shuffle_records_written", 0):>12,} out {s.get("output_records", 0):>12,}')
