"""16:9 slide figure of the added-feature experiment from ranker_feat_summary.json -> _local/report/final (or $FIG_OUT)."""
import json, os
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE)); OUT = os.environ.get("FIG_OUT", f"{ROOT}/_local/report/final"); os.makedirs(OUT, exist_ok=True)
S = json.load(open(f"{ROOT}/results/ranker/ranker_feat_summary.json")); R = S["recall_eval_split"]
plt.rcParams.update({"font.size": 16, "axes.spines.top": False, "axes.spines.right": False})
rows = [("rules", R["best_rule_variant_hourly_d20"], "#9aa3ad"),
        ("v3", R["gbt_norm_big_k50"], "#1f6fb2")]
for k, c in ((50, "#2a9d6f"), (100, "#d9822b")):
    if f"gbt_feat_k{k}" in R: rows.append((f"+f\n{k}", R[f"gbt_feat_k{k}"], c))
fig, ax = plt.subplots(1, 5, figsize=(16, 9), gridspec_kw={"wspace": 0.5, "width_ratios": [1, 1, 1, 1, 1.5]})
for a, (key, title) in zip(ax, (("total", "Weighted Recall@20"), ("clicks", "clicks"), ("carts", "carts"), ("orders", "orders"))):
    v = [r[1][key] for r in rows]
    a.bar(range(len(rows)), v, color=[r[2] for r in rows], width=0.7)
    a.set_ylim(min(v) - 0.012, max(v) + 0.009); a.set_title(title, fontsize=18)
    for i, x in enumerate(v): a.text(i, x + 0.0006, f"{x:.4f}", ha="center", va="bottom", rotation=90, fontsize=12)
    a.set_xlim(-0.75, len(rows) - 0.4); a.set_xticks(range(len(rows))); a.set_xticklabels([r[0] for r in rows], fontsize=12); a.tick_params(axis="y", labelsize=12)
a = ax[4]; G = ["rule_order", "matrix", "session_item", "session", "item"]; GC = ["#9aa3ad", "#1f6fb2", "#d9822b", "#7b5ea7", "#2a9d6f"]
last = sorted(S["rounds"])[0] if "k50" not in S["rounds"] else "k50"
M = S["rounds"][last]["models"]; left = [0, 0, 0]
for g, c in zip(G, GC):
    v = [M[t]["importance_by_group"].get(g, 0) for t in ("clicks", "carts", "orders")]
    a.barh(range(3), v, left=left, color=c, label=g.replace("_", " ")); left = [x + y for x, y in zip(left, v)]
a.set_yticks(range(3)); a.set_yticklabels(["clicks", "carts", "orders"], fontsize=13); a.set_xlim(0, 1); a.invert_yaxis()
a.set_title("Feature importance\nby group (k=%s)" % last[1:], fontsize=15); a.tick_params(axis="x", labelsize=12)
a.legend(loc="upper center", bbox_to_anchor=(0.5, -0.07), ncol=2, fontsize=12, frameon=False)
fig.suptitle("Added features and a wider candidate pool (evaluation week, official evaluator)", fontsize=20)
fig.subplots_adjust(bottom=0.2)
fig.text(0.42, 0.03, "rules = best rule variant (hourly, 20 neighbours); v3 = GBT, 150 trees, depth 6, 50 candidates;\n+f 50 / +f 100 = same model + added features, 50 / 100 candidates per list. Axes of the recall panels do not start at zero.", ha="center", fontsize=12)
for e in ("png", "pdf"): fig.savefig(f"{OUT}/slides_fig_ranker_features.{e}", dpi=200, bbox_inches="tight")
