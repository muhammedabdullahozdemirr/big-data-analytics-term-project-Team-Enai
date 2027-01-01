import json, os, runpy, sys, tempfile
import os, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); from paths import rp, ROOT
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__)); OUT = os.environ.get("FIG_OUT", f"{ROOT}/_local/report/final"); os.makedirs(OUT, exist_ok=True)
os.environ["REPORT_OUT"] = tempfile.mkdtemp(); argv = sys.argv; sys.argv = [argv[0]]
G = runpy.run_path(f"{HERE}/report_outputs.py"); sys.argv = argv; plt.close("all")
e1, rows, e3, lap, lc, mean, sd, SHORT = (G[k] for k in ("e1", "rows", "e3", "lap", "lc", "mean", "sd", "SHORT"))
BLUE, ORANGE, GREEN, GREY, RED = "#0072B2", "#D55E00", "#009E73", "#666666", "#B2182B"
WD = json.load(open(rp("why_distributed.json")))


def style(base):
    plt.rcParams.update(plt.rcParamsDefault)
    plt.rcParams.update({"font.family": "sans-serif", "font.size": base, "axes.labelsize": base, "xtick.labelsize": base, "ytick.labelsize": base, "legend.fontsize": base, "axes.titlesize": base + 2,
                         "axes.linewidth": 1.0 if base > 10 else 0.6, "pdf.fonttype": 42})


def clean(axs):
    for a in axs: a.spines["top"].set_visible(False); a.spines["right"].set_visible(False)


def save(fig, name):
    fig.savefig(f"{OUT}/{name}.pdf"); fig.savefig(f"{OUT}/{name}.png", dpi=200); plt.close(fig); print(f"{OUT}/{name}.png")


def why(ax, big):
    lw, ms, cs = (2.6, 10, 5) if big else (1.2, 4, 2)
    T = {(r["config"], r["scale"]): r for r in WD["scaling_table"]}
    for cfg, lab, col, mk in (("w4_n2std2", "Cluster: 4 × n2-standard-2", BLUE, "o"), ("single_n2std8", "Single node: 1 × n2-standard-8, default", ORANGE, "s"), ("single_n2std8_tuned", "Single node: 1 × n2-standard-8, tuned", GREEN, "D")):
        ks = [k for k in (1, 2, 4) if T[(cfg, k)]["status"] == "ok"]
        ax.errorbar(ks, [T[(cfg, k)]["compute_mean_s"] for k in ks], yerr=[T[(cfg, k)]["compute_std_s"] or 0 for k in ks], color=col, marker=mk, ms=ms, lw=lw, capsize=cs, label=lab)
    top = max(r["compute_mean_s"] for r in WD["scaling_table"] if r["status"] == "ok") * 1.12; ax.set_ylim(0, top); last = T[("single_n2std8", 2)]["compute_mean_s"]
    ax.plot([2, 4], [last, top * 0.86], color=ORANGE, lw=lw * 0.6, ls=":"); ax.plot([4], [top * 0.86], marker="X", color=RED, ms=ms * 1.6, ls="none", label="Single node default at 4×: failed (driver OOM-killed), no time measured")
    l = WD["laptop_reference"]; ax.errorbar([1], [l["compute_mean_s"]], yerr=[l["compute_std_s"]], marker="*", color=GREY, ms=ms * 1.7, ls="none", capsize=cs, label="Laptop M2 Pro, 1× (different hardware)")
    ax.set_xticks([1, 2, 4]); ax.set_xticklabels(["1×\n217 M events", "2×\n433 M events", "4×\n867 M events"]); ax.set_xlim(0.8, 4.25)
    ax.set_xlabel("Data size (× full OTTO train set)"); ax.set_ylabel("Compute time (s)"); ax.legend(frameon=False, loc="upper left"); clean([ax])


def configs(big):
    lw, ms, cs = (2.4, 9, 4) if big else (1.1, 3.5, 1.5)
    fig, ax = plt.subplots(1, 3, figsize=(13.33, 7.5) if big else (7.0, 2.0), gridspec_kw={"width_ratios": [1, 1.4, 1.15]}, constrained_layout=True)
    W = [2, 3, 4, 5]; ax[0].plot(W, [w / 2 for w in W], ls="--", color=GREY, lw=lw * 0.6, label="ideal")
    for pct, col, mk in ((100, BLUE, "o"), (25, ORANGE, "s")):
        ws = [w for w in W if (pct, w) in e1]; ax[0].plot(ws, [mean(e1[(pct, 2)]) / mean(e1[(pct, w)]) for w in ws], color=col, marker=mk, ms=ms, lw=lw, label=f"{pct}% data")
    ax[0].set_xlabel("Workers (e2-standard-2)"); ax[0].set_ylabel("Speed-up vs. 2 workers"); ax[0].set_xticks(W); ax[0].legend(frameon=False, loc="upper left"); ax[0].set_title("(a) Number of workers")
    bars = ([("Laptop M2 Pro (10)", lc, GREY)] if lap else []) + [(f'{n.replace("x ", "×", 1).replace("standard", "std").replace(", 1 exec/worker", "*")} ({rows[n]["vcpu"]}{"" if rows[n]["plat"] == "Intel Broadwell" else ", " + SHORT.get(rows[n]["plat"], rows[n]["plat"])})', rows[n]["comp"], BLUE)
            for n in ("1x e2-std-8", "2x e2-std-4", "4x e2-std-2", "4x e2-std-2, 1 exec/worker", "4x e2-highmem-2", "4x n2-std-2", "5x e2-std-2") if n in rows]
    y = list(range(len(bars)))[::-1]
    ax[1].barh(y, [mean(b[1]) for b in bars], xerr=[sd(b[1]) for b in bars], color=[b[2] for b in bars], height=0.62, error_kw={"lw": lw * 0.6, "capsize": cs})
    ax[1].set_yticks(y); ax[1].set_yticklabels([b[0] for b in bars]); ax[1].set_xlabel("Compute time, full data (s)"); ax[1].set_title("(b) Machine type (vCPUs)")
    pts = [(e3[k][0], e3[k][1]) for k in ("16", "64", "200", "512") if k in e3]
    ax[2].errorbar([p[0] for p in pts], [mean(p[1]) for p in pts], yerr=[sd(p[1]) for p in pts], color=BLUE, marker="o", ms=ms, lw=lw, capsize=cs, label="AQE off")
    if "200 start, AQE on" in e3:
        v = e3["200 start, AQE on"][1]; ax[2].errorbar([200], [mean(v)], yerr=[sd(v)], color=ORANGE, marker="D", ms=ms * 1.1, lw=0, elinewidth=lw * 0.7, capsize=cs, label="AQE on")
    ax[2].set_xscale("log"); ax[2].set_xticks([16, 64, 200, 512]); ax[2].set_xticklabels(["16", "64", "200", "512"]); ax[2].minorticks_off()
    ax[2].set_xlabel("Shuffle partitions"); ax[2].set_ylabel("Compute time (s)"); ax[2].legend(frameon=False, loc="upper right", handlelength=1.0, handletextpad=0.4, borderaxespad=0.1); ax[2].set_ylim(700, None); ax[2].set_title("(c) Shuffle partitions")
    clean(ax); return fig


def freshness():
    STY = {"static": ("Static", GREY, "o", "--"), "daily": ("Daily", BLUE, "s", "-"), "hourly": ("Hourly", ORANGE, "^", "-")}
    runs = {v: json.load(open(f"{ROOT}/results/freshness/full_{v}_100pct.json")) for v in STY}
    assert all(r["leakage_check"]["violations"] == 0 and r["matrix_sample"] == "session % 100 < 100" for r in runs.values())
    rec = {v: [runs[v]["by_day"][str(d)]["recall20"]["total"] for d in range(7)] for v in STY}; x = list(range(7))
    fig, ax = plt.subplots(1, 2, figsize=(13.33, 7.5), constrained_layout=True)
    for v, (label, col, mk, ls) in STY.items():
        ax[0].plot(x, rec[v], color=col, marker=mk, ms=10, lw=2.6, ls=ls, label=label)
        if v != "static": ax[1].plot(x, [1000 * (b - s) for b, s in zip(rec[v], rec["static"])], color=col, marker=mk, ms=10, lw=2.6, ls=ls, label=label)
    ax[1].axhline(0, color=GREY, lw=1.4, ls="--"); ax[0].set_ylabel("Recall@20"); ax[1].set_ylabel("Gain over static (× 10⁻³)"); ax[0].set_title("(a) Recall@20 by refresh policy"); ax[1].set_title("(b) Gain over the static matrix")
    for p in ax: p.set_xlabel("Day of test week"); p.set_xticks(x)
    ax[0].legend(frameon=False, loc="lower left"); ax[1].legend(frameon=False, loc="upper left"); clean(ax); return fig


style(8); fig, ax = plt.subplots(figsize=(5.2, 3.0), constrained_layout=True); why(ax, False); ax.legend(frameon=False, loc="upper left", fontsize=6.5); save(fig, "fig_why_distributed")
style(16); fig, ax = plt.subplots(figsize=(13.33, 7.5), constrained_layout=True); why(ax, True); ax.set_title("Compute time vs. data size, same CPU platform (Intel Ice Lake, 8 vCPUs)"); save(fig, "slides_fig_why_distributed")
style(15); save(configs(True), "slides_fig_configs")
style(18); save(freshness(), "slides_fig_freshness")
