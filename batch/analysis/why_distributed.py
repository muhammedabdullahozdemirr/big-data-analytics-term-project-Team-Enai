import glob, json, os, statistics as st, sys
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, rglob, lp, evpath

J = lambda p: json.load(open(p))
e6 = J(rp("e6_summary.json")); an = J(rp("shuffle_anatomy.json"))["groups"]; fails = J(rp("e6_single_failures.json"))
CFG = {"w4_n2std2": "4 x n2-standard-2 cluster (1 executor per worker, 5900m x 2 cores)", "single_n2std8": "1 x n2-standard-8, Dataproc default executors", "single_n2std8_tuned": "1 x n2-standard-8, tuned (2 executors, 9600m x 4 cores, driver 4096m)"}
rows = []
for cfg, name in CFG.items():
    for k in (1, 2, 4):
        v = e6["summary"].get(f"{cfg}_x{k}")
        if v: rows.append({"config": cfg, "config_name": name, "scale": k, "status": "ok", "n": v["n"], "compute_mean_s": v["compute_mean_s"], "compute_std_s": v["compute_std_s"], "disk_spill_gb": v["spill_gb"],
                           "peak_node_ram_gib": v["mem_peak_gib"], "executors_lost_per_run": v["executors_lost"], "shuffle_gb": v["shuffle_gb"], "source": "results/batch/e6/e6_summary.json"})
        else:
            f = [x for x in fails if x["label"].startswith(f"e6_{cfg}_x{k}_")]
            if f: rows.append({"config": cfg, "config_name": name, "scale": k, "status": "failed: driver killed by the Dataproc oom-killer (exit 143)", "attempts": len(f), "compute_mean_s": None,
                               "s_from_submit_to_failure": [round(x["t_fail"] - x["t_submit"]) for x in f], "source": "results/batch/e6/e6_single_failures.json, results/gcp_log_evidence/driver_kill_lines.txt"})
pw = lambda d: all("AC Power" in d.get(k, {}).get("pmset_batt", "") and d.get(k, {}).get("lowpowermode", "").split()[-1:] == ["0"] for k in ("power_before", "power_after"))
lap_all = [J(f) for f in sorted(rglob("lref*_p100_r?.json"))]; lap = [d for d in lap_all if pw(d)]; lc = [d["timings"]["total_s"] - d["timings"]["session_s"] for d in lap]
laptop = {"config": "laptop", "config_name": "Laptop, Apple M2 Pro, Spark local[*], 10 cores (different hardware, not a cloud node)", "scale": 1, "n": len(lc), "compute_mean_s": round(st.mean(lc), 1), "compute_std_s": round(st.stdev(lc), 1),
          "compute_runs_s": [round(x, 1) for x in lc], "runs_used": [d["label"] for d in lap], "power": "AC power, Low Power Mode off, recorded with pmset before and after each run",
          "runs_excluded": [{"label": d["label"], "compute_s": round(d["timings"]["total_s"] - d["timings"]["session_s"], 1), "reason": "power state was not recorded"} for d in lap_all if not pw(d)], "source": "results/local/lref2_p100_r*.json"}
chk = J(lp("local/jsonl_vs_parquet_check.json"))[0]; e1 = J(rp("e1_w2_e2std2_p100_r1.json")); g = an["i2_w4_n2std2_1x_unpacked"]; gp = an["i2_w4_n2std2_1x_packed"]
S = {s["role"]: s for s in g["stages"] if s["phase"] == "matrix_write_s"}; T = {s["role"]: s for s in g["stages"] if s["phase"] == "topk_count_s"}; SP = {s["role"]: s for s in gp["stages"] if s["phase"] == "matrix_write_s"}
A = "results/batch/analysis/shuffle_anatomy.json (i2_w4_n2std2_1x_unpacked, mean of 3 runs)"
funnel = [
    {"step": "raw JSON lines (train.jsonl)", "bytes": chk["jsonl_bytes"], "gb": round(chk["jsonl_bytes"] / 1e9, 2), "measured": True, "source": "results/local/jsonl_vs_parquet_check.json"},
    {"step": "Parquet (train.parquet)", "bytes": chk["parquet_bytes"], "gb": round(chk["parquet_bytes"] / 1e9, 2), "measured": True, "source": "results/local/jsonl_vs_parquet_check.json"},
    {"step": "events / sessions", "rows": chk["parquet_events"], "sessions": chk["parquet_sessions"], "measured": True, "source": "results/local/jsonl_vs_parquet_check.json"},
    {"step": "rows shuffled by session (session grouping stage)", "rows": S["session"]["shuffle_records_written"], "gb": S["session"]["shuffle_write_gb"], "measured": True, "source": A,
     "note": "fewer rows than events; the reason was not isolated (the job keeps only the last 30 events of a session)"},
    {"step": "raw ordered pairs (before any aggregation)", "rows": e1["fingerprint"]["sum_count"], "measured": True, "source": "results/batch/e1/e1_w2_e2std2_p100_r1.json fingerprint sum_count (sum of all pair counts)"},
    {"step": "rows sent to the pair shuffle after local pre-aggregation", "rows": S["pairs"]["shuffle_records_written"], "gb": S["pairs"]["shuffle_write_gb"], "gb_packed_key": SP["pairs"]["shuffle_write_gb"],
     "rows_per_raw_pair": round(S["pairs"]["shuffle_records_written"] / e1["fingerprint"]["sum_count"], 4), "measured": True, "source": A + "; packed key size from i2_w4_n2std2_1x_packed"},
    {"step": "distinct ordered pairs (count matrix rows)", "rows": e1["fingerprint"]["rows"], "rows_written_by_final_stage": S["final"]["output_records"], "measured": True, "source": "results/batch/e1/e1_w2_e2std2_p100_r1.json fingerprint rows; " + A},
    {"step": "rows shuffled by item for top-20", "rows": T["topk_map"]["shuffle_records_written"], "gb": T["topk_map"]["shuffle_write_gb"], "matrix_parquet_read_gb": T["topk_map"]["input_gb"], "measured": True, "source": A},
    {"step": "top-20 neighbour rows / items", "rows": e1["topk"]["count"]["rows"], "items": e1["topk"]["count"]["items"], "measured": True, "source": "results/batch/e1/e1_w2_e2std2_p100_r1.json topk.count"}]
out = {"notes": {"compute_s": "total - session start; mean over n runs", "peak_node_ram_gib": e6["notes"]["mem_peak_gib"], "data_scaling": "2x and 4x are the full train set repeated with shifted session and item ids (batch/e6_gen.py)",
                 "cpu": "all cloud rows ran on Intel Ice Lake nodes (results/gcp_log_evidence/cpu_platform_lines.txt); the laptop is different hardware and is shown only as a reference point",
                 "estimates": "no value in this file is an estimate; every row names its source file"},
       "scaling_table": rows, "laptop_reference": laptop, "data_funnel": funnel}
json.dump(out, open(rp("why_distributed.json"), "w"), indent=1)
for r in rows: print(r["config"], r["scale"], r["status"], r.get("compute_mean_s"), r.get("compute_std_s"), r.get("disk_spill_gb"), r.get("peak_node_ram_gib"), r.get("executors_lost_per_run"), r.get("s_from_submit_to_failure"))
print(laptop)
for f in funnel: print({k: v for k, v in f.items() if k not in ("source", "note", "measured")})
