import json, os
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, ROOT
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = os.environ.get("FIG_OUT", f"{ROOT}/_local/report/final"); os.makedirs(OUT, exist_ok=True)
J = lambda n: json.load(open(rp(f"{n}.json")))
BLUE, ORANGE, GREEN, GREY, RED = "#0072B2", "#D55E00", "#009E73", "#666666", "#B2182B"
plt.rcParams.update({"font.family": "sans-serif", "font.size": 16, "axes.labelsize": 16, "xtick.labelsize": 15, "ytick.labelsize": 15, "legend.fontsize": 15, "axes.titlesize": 18, "axes.linewidth": 1.0, "pdf.fonttype": 42})
def clean(axs):
    for a in axs: a.spines["top"].set_visible(False); a.spines["right"].set_visible(False)
def save(fig, name): fig.savefig(f"{OUT}/{name}.pdf"); fig.savefig(f"{OUT}/{name}.png", dpi=200); plt.close(fig); print(f"{OUT}/{name}.png")

S = J("scaling_4x"); H = J("highmem_single"); F = J("fault_injection"); PJ = J("projection")

fig, ax = plt.subplots(1, 2, figsize=(13.33, 7.5), constrained_layout=True)
for k, col, mk, lab in (("x1", ORANGE, "s", "1× data (217 M events)"), ("x4", BLUE, "o", "4× data (867 M events)")):
    rs = [r for r in S["n2_standard_2"][k] if r.get("compute_mean_s")]
    ax[0].errorbar([r["workers"] for r in rs], [r["compute_mean_s"] for r in rs], yerr=[r["compute_std_s"] or 0 for r in rs], color=col, marker=mk, ms=10, lw=2.6, capsize=5, label=lab)
    ax[1].plot([r["workers"] for r in rs], [r["efficiency"] for r in rs], color=col, marker=mk, ms=10, lw=2.6, label=f'{lab.split(" (")[0]}, base {rs[0]["base_workers"]} workers')
ax[1].axhline(1, color=GREY, ls="--", lw=1.4); ax[1].text(5.05, 1.004, "ideal", color=GREY, ha="right", va="bottom", fontsize=14)
ax[0].set_ylim(0, None); ax[0].set_ylabel("Compute time (s)"); ax[0].set_title("(a) Time"); ax[1].set_ylim(0.6, 1.08); ax[1].set_ylabel("Parallel efficiency"); ax[1].set_title("(b) Efficiency")
for a in ax: a.set_xticks([2, 3, 4, 5]); a.set_xlabel("Workers (n2-standard-2, Ice Lake)"); a.legend(frameon=False, loc="upper right" if a is ax[0] else "lower left")
clean(ax); save(fig, "slides_fig_scaling_4x")

rows = H["rows"]; names = ["1 × n2-\nhighmem-8\n(64 GB)", "4 × n2-\nstandard-2\n(cluster)", "1 × n2-\nstandard-8\ntuned, 32 GB"]; cols = [GREEN, BLUE, ORANGE]
fig, ax = plt.subplots(1, 3, figsize=(13.33, 7.5), constrained_layout=True)
for a, key, err, tit, fmt in ((ax[0], "compute_mean_s", "compute_std_s", "(a) Compute time (s)", "{:.0f}"), (ax[1], "disk_spill_gb", None, "(b) Disk spill (GB)", "{:.1f}"), (ax[2], "usd_per_run", None, "(c) Cost per run ($)", "{:.3f}")):
    v = [r[key] for r in rows]; b = a.bar(range(3), v, yerr=[r[err] or 0 for r in rows] if err else None, color=cols, width=0.62, capsize=5)
    for i, x in enumerate(v): a.text(i, x + max(v) * 0.03, fmt.format(x), ha="center", va="bottom", fontsize=15)
    a.set_xticks(range(3)); a.set_xticklabels(names, fontsize=14); a.set_title(tit); a.set_ylim(0, max(v) * 1.15 if max(v) else 1)
clean(ax); save(fig, "slides_fig_highmem_single")

b = F["base"]; runs = [("No fault\n(same cluster)", b["compute_s"], GREY), ("Executor killed\n(pkill -9)", F["executor_kill"]["compute_s"], BLUE), ("Worker VM\nstopped", F["vm_stop"]["compute_s"], RED)]
fig, ax = plt.subplots(figsize=(13.33, 7.5), constrained_layout=True)
ax.bar(range(3), [r[1] for r in runs], color=[r[2] for r in runs], width=0.55)
for i, (key, r) in enumerate((("base", b), ("executor_kill", F["executor_kill"]), ("vm_stop", F["vm_stop"]))):
    extra = "" if key == "base" else f'\njob finished, same fingerprint\n{r["tasks_not_successful"]} failed tasks, {r["tasks_in_resubmitted_attempts"]} tasks in re-run stages'
    ax.text(i, runs[i][1] + 12, f"{runs[i][1]:.0f} s{extra}", ha="center", va="bottom", fontsize=14)
ax.set_xticks(range(3)); ax.set_xticklabels([r[0] for r in runs]); ax.set_ylabel("Compute time, 1× data (s)"); ax.set_ylim(0, max(r[1] for r in runs) * 1.25); ax.set_xlim(-0.5, 2.6); clean([ax]); save(fig, "slides_fig_fault_injection")

fig, ax = plt.subplots(figsize=(13.33, 7.5), constrained_layout=True)
for name, col, mk in (("cluster 4 x n2-standard-2", BLUE, "o"), ("single 1 x n2-standard-8 tuned", ORANGE, "D")):
    v = PJ["time"][name]; ks = [p["scale"] for p in v["points"]]; ax.plot(ks, [p["compute_mean_s"] / 3600 for p in v["points"]], color=col, marker=mk, ms=10, lw=2.6, label=name.replace(" x ", " × ") + " (measured)")
    lo, hi = sorted(v["projected_13x_h"].values()); ax.plot([4, 13], [v["points"][-1]["compute_mean_s"] / 3600, (lo + hi) / 2], color=col, ls=":", lw=2)
    ax.errorbar([13], [(lo + hi) / 2], yerr=[(hi - lo) / 2], color=col, marker=mk, mfc="white", ms=12, capsize=7, lw=2); ax.text(13.25, (lo + hi) / 2, f"{lo:.1f}–{hi:.1f} h", color=col, va="center", fontsize=15)
ax.plot([4], [PJ["highmem_4x_measured"]["compute_mean_s"] / 3600], marker="^", color=GREEN, ms=12, ls="none", label="1 × n2-highmem-8 (measured at 4× only)")
ax.axvspan(4.4, 14.6, color="#EEEEEE", zorder=0); ax.text(9.5, 0.12, "projection, not measured (two fits: linear and power law)", ha="center", color=GREY, fontsize=15)
ax.set_xticks([1, 2, 4, 13]); ax.set_xticklabels(["1×", "2×", "4×", "13×\n(≈ 1 year)"]); ax.set_xlim(0.5, 14.6); ax.set_ylim(0, None); ax.set_xlabel("Data size (× full OTTO train set)"); ax.set_ylabel("Compute time (hours)")
ax.legend(frameon=False, loc="upper left"); clean([ax]); save(fig, "slides_fig_projection_13x")
