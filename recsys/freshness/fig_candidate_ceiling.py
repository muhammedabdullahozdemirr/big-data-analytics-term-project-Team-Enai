import argparse, json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--json", default=os.path.join(RES, "candidate_ceiling.json"))
ap.add_argument("--out", default=os.path.join(ROOT, "_local", "report", "final", "fig_candidate_ceiling"))
a = ap.parse_args()

R = json.load(open(a.json))
S, KS = R["systems"], [str(k) for k in R["k"]]
assert all(s["leakage_check"]["violations"] == 0 for s in S.values())
assert all(s["k20_check"]["hits_equal"] for s in S.values() if "k20_check" in s)
BLUE, ORANGE, GREEN, GREY = "#0072B2", "#D55E00", "#009E73", "#666666"
LINES = [("count_static", "Count, static", GREY, "o", "--"), ("typed_static", "Typed, static", BLUE, "s", "--"),
         ("count_hourly", "Count, hourly", GREY, "o", "-"), ("final_typed_hourly", "Typed, hourly (final)", ORANGE, "^", "-")]
x = list(range(len(KS)))

plt.rcParams.update({"font.family": "sans-serif", "font.size": 16, "axes.labelsize": 18, "xtick.labelsize": 16, "ytick.labelsize": 16, "legend.fontsize": 15,
                     "axes.titlesize": 18, "axes.linewidth": 1.0, "pdf.fonttype": 42})
fig, ax = plt.subplots(1, 2, figsize=(16, 9), constrained_layout=True)
for key, label, col, mk, ls in LINES:
    if key in S:
        ax[0].plot(x, [S[key]["by_k"][k]["recall"]["total"] for k in KS], color=col, marker=mk, ms=10, lw=2.5, ls=ls, label=label)
f = S["final_typed_hourly"]["by_k"]
for k, xi in zip(KS, x):
    ax[0].annotate(f"{f[k]['recall']['total']:.4f}", (xi, f[k]["recall"]["total"]), textcoords="offset points", xytext=(-14, 14) if xi else (10, 30), ha="right" if xi else "left", fontsize=15, color=ORANGE)
ax[0].set_ylabel("Weighted recall (Recall@20 denominator)"); ax[0].set_title("Recall of the candidate list"); ax[0].legend(loc="lower right", frameon=False)
for t, col, mk in (("clicks", BLUE, "o"), ("carts", GREEN, "s"), ("orders", ORANGE, "^")):
    ax[1].plot(x, [f[k]["recall"][t] for k in KS], color=col, marker=mk, ms=10, lw=2.5, label=t.capitalize())
ax[1].set_ylabel("Recall"); ax[1].set_title("Final system, by event type"); ax[1].legend(loc="lower right", frameon=False)
for p in ax:
    p.set_xlabel("Candidates per session (k)"); p.set_xticks(x); p.set_xticklabels(KS); p.grid(axis="y", lw=0.6, alpha=0.4)
    p.spines[["top", "right"]].set_visible(False)
os.makedirs(os.path.dirname(a.out), exist_ok=True)
fig.savefig(a.out + ".pdf"); fig.savefig(a.out + ".png", dpi=150)
print(a.out)
