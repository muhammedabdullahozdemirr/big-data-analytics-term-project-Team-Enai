import argparse, json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--out", default=os.path.join(ROOT, "_local", "report", "fig_freshness.pdf"))
a = ap.parse_args()

DAYS = [str(d) for d in range(7)]
BLUE, ORANGE, GREY = "#0072B2", "#D55E00", "#666666"
STYLE = {"static": ("Static", GREY, "o", "--"), "daily": ("Daily", BLUE, "s", "-"), "hourly": ("Hourly", ORANGE, "^", "-")}
runs = {v: json.load(open(f"{RES}/full_{v}_100pct.json")) for v in STYLE}
assert all(r["leakage_check"]["violations"] == 0 and r["matrix_sample"] == "session % 100 < 100" for r in runs.values())
rec = {v: [runs[v]["by_day"][d]["recall20"]["total"] for d in DAYS] for v in STYLE}
x = list(range(7))

plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.labelsize": 8, "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 7,
                     "axes.linewidth": 0.6, "pdf.fonttype": 42})
fig, ax = plt.subplots(1, 2, figsize=(3.5, 2.2), constrained_layout=True)
for v, (label, col, mk, ls) in STYLE.items():
    ax[0].plot(x, rec[v], color=col, marker=mk, ms=3, lw=1.0, ls=ls, label=label)
    if v != "static":
        ax[1].plot(x, [1000 * (b - s) for b, s in zip(rec[v], rec["static"])], color=col, marker=mk, ms=3, lw=1.0, ls=ls, label="_")
ax[1].axhline(0, color=GREY, lw=0.8, ls="--")
ax[0].set_ylabel("Recall@20"); ax[1].set_ylabel(r"Gain over static ($\times10^{-3}$)")
for p, tag, pos in zip(ax, ("(a)", "(b)"), ((0.05, 0.05), (0.05, 0.88))):
    p.set_xlabel("Day of test week"); p.set_xticks(x)
    p.text(*pos, tag, transform=p.transAxes)
fig.legend(*ax[0].get_legend_handles_labels(), loc="outside upper center", ncol=3, frameon=False, handlelength=1.8, borderpad=0, columnspacing=1.2)
os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
fig.savefig(a.out)
print(os.path.abspath(a.out))
for v in STYLE:
    print(v, rec[v])
