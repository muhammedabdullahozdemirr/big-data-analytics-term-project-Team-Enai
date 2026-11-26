import json, glob, sys, statistics
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
P = sys.argv[1]; EX = json.load(open(sys.argv[2]))
runs = [json.load(open(f)) for f in sorted(glob.glob(f"{P}/b2_local*_rep*.json"))]
salt = [json.load(open(f)) for f in sorted(glob.glob(f"{P}/b3_local8_salt16_rep*.json"))]
def heavy(r):  # stage with the most total task time (the join+pair stage)
    return max(r["stages"].values(), key=lambda s: s["sum_ms"])
by = {}
for r in runs: by.setdefault(r["master"], []).append(r)
order = sorted(by, key=lambda m: int(m[6:-1]))
rows = []
for m in order:
    rs = by[m]; h = [heavy(r) for r in rs]
    rows.append({"master": m, "threads": int(m[6:-1]), "runs": len(rs), "wall_s": [r["t_total_s"] for r in rs], "wall_mean_s": round(statistics.mean(r["t_total_s"] for r in rs), 1),
                 "compute_s": [r["t_compute_s"] for r in rs], "shuffle_write_gb": round(statistics.mean(r["shuffle_write_bytes"] for r in rs) / 1e9, 3), "shuffle_read_gb": round(statistics.mean(r["shuffle_read_bytes"] for r in rs) / 1e9, 3),
                 "jvm_peak_rss_gib": [r.get("jvm_peak_rss_gib") for r in rs], "raw_pairs": rs[0]["raw_pairs"], "distinct_pairs": rs[0]["distinct_pairs"],
                 "heaviest_stage_tasks": h[0]["tasks"], "heaviest_stage_max_ms": [x["max_ms"] for x in h], "heaviest_stage_median_ms": [x["median_ms"] for x in h], "heaviest_stage_max_over_median": [x["max_over_median"] for x in h]})
base = rows[0]["wall_mean_s"]
for r in rows: r["speedup_vs_local1"] = round(base / r["wall_mean_s"], 2); r["parallel_efficiency"] = round(base / r["wall_mean_s"] / r["threads"], 2)
S = None
if salt:
    h = [heavy(r) for r in salt]; ref = by.get("local[8]", [])
    S = {"salt": 16, "runs": len(salt), "wall_s": [r["t_total_s"] for r in salt], "wall_mean_s": round(statistics.mean(r["t_total_s"] for r in salt), 1),
         "shuffle_write_gb": round(statistics.mean(r["shuffle_write_bytes"] for r in salt) / 1e9, 3), "heaviest_stage_max_over_median": [x["max_over_median"] for x in h],
         "all_stages_max_over_median_salted": [[s["max_over_median"] for s in sorted(r["stages"].values(), key=lambda s: -s["sum_ms"])[:3]] for r in salt],
         "all_stages_max_over_median_unsalted_local8": [[s["max_over_median"] for s in sorted(r["stages"].values(), key=lambda s: -s["sum_ms"])[:3]] for r in ref],
         "distinct_pairs_equal_to_unsalted": all(r["distinct_pairs"] == ref[0]["distinct_pairs"] and r["raw_pairs"] == ref[0]["raw_pairs"] for r in salt) if ref else None}
# B4: measured shuffle vs report upper bound (scaled to 10 %)
raw10 = rows[0]["raw_pairs"]
B4 = {"sample_pct": 10, "raw_pairs_10pct": raw10, "upper_bound_8B_gb": round(raw10 * 8 / 1e9, 3), "upper_bound_12B_gb": round(raw10 * 12 / 1e9, 3), "upper_bound_24B_gb": round(raw10 * 24 / 1e9, 3),
      "measured_shuffle_write_gb_local8": rows[-1]["shuffle_write_gb"], "measured_shuffle_read_gb_local8": rows[-1]["shuffle_read_gb"],
      "measured_over_8B_bound": round(rows[-1]["shuffle_write_gb"] / (raw10 * 8 / 1e9), 3),
      "report_full_data_upper_bounds_gb": {"8B": EX["raw_gb_8B"], "12B": EX["raw_gb_12B"], "24B": EX["raw_gb_24B"]},
      "linear_scaling_of_measured_to_100pct_gb_estimate": round(rows[-1]["shuffle_write_gb"] * 10, 1)}
json.dump({"b2": rows, "b3_salting": S, "b4_shuffle": B4}, open(f"{P}/b2_b3_b4_summary.json", "w"), indent=1)
print(json.dumps({"b2": [{k: r[k] for k in ("master", "wall_mean_s", "speedup_vs_local1", "parallel_efficiency", "shuffle_write_gb", "jvm_peak_rss_gib", "heaviest_stage_max_over_median")} for r in rows], "b3": S, "b4": B4}, indent=1))
fig, axs = plt.subplots(1, 2, figsize=(10, 3.8))
th = [r["threads"] for r in rows]
axs[0].plot(th, [r["speedup_vs_local1"] for r in rows], "o-", color="#4C72B0", label="measured"); axs[0].plot(th, th, "--", color="gray", lw=1, label="ideal")
for r in rows:
    axs[0].scatter([r["threads"]] * len(r["wall_s"]), [base / w for w in r["wall_s"]], color="#4C72B0", s=12, alpha=.5)
axs[0].set_xlabel("local[n] threads"); axs[0].set_ylabel("speed-up vs local[1]"); axs[0].set_title("Spark co-visitation, 10 % sample"); axs[0].legend(); axs[0].set_xticks(th)
axs[1].bar([str(t) for t in th], [r["wall_mean_s"] for r in rows], color="#4C72B0"); axs[1].set_xlabel("local[n] threads"); axs[1].set_ylabel("wall time (s), mean of 2"); axs[1].set_title("Wall time")
fig.tight_layout(); fig.savefig(f"{P}/b2_speedup.png", dpi=150)
