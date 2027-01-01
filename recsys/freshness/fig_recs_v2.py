import argparse, json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--json", default=os.path.join(RES, "recs_v2.json"))
ap.add_argument("--ceiling", default=os.path.join(RES, "candidate_ceiling.json"))
ap.add_argument("--out", default=os.path.join(ROOT, "_local", "report", "final", "fig_recs_v2"))
ap.add_argument("--table", default=os.path.join(ROOT, "_local", "report", "final", "tab_recs_v2_ablation"))
a = ap.parse_args()

R = json.load(open(a.json))
S, KS = R["systems"], [str(k) for k in R["k"]]
OLD = json.load(open(a.ceiling))["systems"]["final_typed_hourly"]["by_k"]
assert all(s["leakage_check"]["violations"] == 0 for s in S.values())
assert S["v2_static_d20"]["official_evaluator_check"]["equal_to_polars_hits"]
assert OLD["20"]["recall"] == R["baseline_final_system_recall20"]
BLUE, ORANGE, GREEN, GREY = "#0072B2", "#D55E00", "#009E73", "#666666"
TYPES = ("clicks", "carts", "orders", "total")
rec = lambda s, k="20": S[s]["by_k"][k]["recall"]

# ablation table: full static rules, then one rule switched off (or changed) at a time
full = rec("v2_static_d20")
ROWS = [("Final system (old rules, hourly)", OLD["20"]["recall"], None),
        ("New rules, static, 20 neighbours", full, None),
        ("  without history scoring", rec("abl_static_d20_no_history_scoring"), full),
        ("  one list for all types", rec("abl_static_d20_single_list"), full),
        ("  without buy2buy", rec("abl_static_d20_no_buy2buy"), full),
        ("  neighbours by summed weight", rec("abl_static_d20_neighbours_by_weight"), full),
        ("  50 neighbours per item", rec("v2_static_d50"), full),
        ("  hourly refresh", rec("v2_hourly_d20"), full),
        ("  hourly refresh, 50 neighbours", rec("v2_hourly_d50"), full)]
os.makedirs(os.path.dirname(a.table), exist_ok=True)
with open(a.table + ".csv", "w") as f:
    f.write("variant,clicks,carts,orders,weighted,change_vs_new_rules_static_20\n")
    for name, r, ref in ROWS:
        f.write(f"{name.strip()},{r['clicks']:.5f},{r['carts']:.5f},{r['orders']:.5f},{r['total']:.5f},{'' if ref is None else format(r['total'] - ref['total'], '+.5f')}\n")
with open(a.table + ".tex", "w") as f:
    f.write("\\begin{tabular}{lrrrrr}\n\\hline\nVariant & Clicks & Carts & Orders & Weighted & Change \\\\\n\\hline\n")
    for name, r, ref in ROWS:
        ind = "\\quad " if name.startswith("  ") else ""
        f.write(f"{ind}{name.strip()} & {r['clicks']:.5f} & {r['carts']:.5f} & {r['orders']:.5f} & {r['total']:.5f} & {'' if ref is None else format(r['total'] - ref['total'], '+.5f')} \\\\\n")
    f.write("\\hline\n\\end{tabular}\n")

plt.rcParams.update({"font.family": "sans-serif", "font.size": 16, "axes.labelsize": 18, "xtick.labelsize": 16, "ytick.labelsize": 16, "legend.fontsize": 15,
                     "axes.titlesize": 18, "axes.linewidth": 1.0, "pdf.fonttype": 42})
fig, ax = plt.subplots(1, 2, figsize=(16, 9), constrained_layout=True)
BARS = [("Old rules\n(final)", OLD["20"]["recall"], GREY), ("Static\n20 nb.", full, BLUE), ("Static\n50 nb.", rec("v2_static_d50"), BLUE),
        ("Hourly\n20 nb.", rec("v2_hourly_d20"), ORANGE), ("Hourly\n50 nb.", rec("v2_hourly_d50"), ORANGE)]
xb = list(range(len(BARS)))
ax[0].bar(xb, [r["total"] for _, r, _ in BARS], color=[c for _, _, c in BARS], width=0.65)
for xi, (_, r, _) in zip(xb, BARS):
    ax[0].text(xi, r["total"] + 0.001, f"{r['total']:.4f}", ha="center", va="bottom", fontsize=16)
ax[0].set_xticks(xb); ax[0].set_xticklabels([n for n, _, _ in BARS]); ax[0].set_ylim(0.50, 0.575)
ax[0].set_ylabel("Weighted Recall@20"); ax[0].set_title("Recall@20: old rules and new rules")
x = list(range(len(KS)))
LINES = [("Old rules (final)", [OLD[k]["recall"]["total"] for k in KS], GREY, "o", "--"),
         ("New rules, static, 20 nb.", [rec("v2_static_d20", k)["total"] for k in KS], BLUE, "s", "--"),
         ("New rules, static, 50 nb.", [rec("v2_static_d50", k)["total"] for k in KS], BLUE, "s", "-"),
         ("New rules, hourly, 20 nb.", [rec("v2_hourly_d20", k)["total"] for k in KS], ORANGE, "^", "--"),
         ("New rules, hourly, 50 nb.", [rec("v2_hourly_d50", k)["total"] for k in KS], ORANGE, "^", "-")]
for label, y, col, mk, ls in LINES:
    ax[1].plot(x, y, color=col, marker=mk, ms=10, lw=2.5, ls=ls, label=label)
top = LINES[-1][1]
for xi, v in list(zip(x, top))[1:]:
    ax[1].annotate(f"{v:.4f}", (xi, v), textcoords="offset points", xytext=(0, 12), ha="center", fontsize=15, color=ORANGE)
ax[1].set_xticks(x); ax[1].set_xticklabels(KS); ax[1].set_xlabel("Candidates per session (k)"); ax[1].set_ylabel("Weighted recall (Recall@20 denominator)")
ax[1].set_title("Recall ceiling of the candidate list"); ax[1].legend(loc="lower right", frameon=False); ax[1].set_ylim(0.51, 0.68)
for p in ax:
    p.grid(axis="y", lw=0.6, alpha=0.4); p.spines[["top", "right"]].set_visible(False)
fig.savefig(a.out + ".pdf"); fig.savefig(a.out + ".png", dpi=150)
print(a.out); print(open(a.table + ".csv").read())
