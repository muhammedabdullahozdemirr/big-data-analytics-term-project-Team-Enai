"""16:9 slide figures of the ranker from ranker_summary.json (and ranker_feat_summary.json when it exists) -> _local/report/final (or $FIG_OUT)."""
import json, os
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE)); OUT = os.environ.get("FIG_OUT", f"{ROOT}/_local/report/final"); os.makedirs(OUT, exist_ok=True)
S = json.load(open(f"{ROOT}/results/ranker/ranker_summary.json"))
plt.rcParams.update({"font.size": 16, "axes.spines.top": False, "axes.spines.right": False})
C = {"rule": "#9aa3ad", "gbt": "#1f6fb2", "ceil": "#d9822b"}
def save(fig, name):
    for e in ("png", "pdf"): fig.savefig(f"{OUT}/{name}.{e}", dpi=200, bbox_inches="tight")
    plt.close(fig)

R = S["recall_eval_split"]; B = R["baselines"]; M = R["models"]
rows = [("Rules, same pool\n(hourly, 50 nb.)", B["rule_order_same_pool_hourly_d50"], C["rule"]), ("Best rule variant\n(hourly, 20 nb.)", B["best_rule_variant_hourly_d20"], C["rule"]),
        ("GBT re-rank\n50 trees, depth 5", M["gbt_norm"]["recall20"], C["gbt"]), ("GBT re-rank\n150 trees, depth 6", M["gbt_norm_big"]["recall20"], C["gbt"])]
fig, ax = plt.subplots(1, 4, figsize=(16, 9), gridspec_kw={"wspace": 0.42})
for a, (key, title) in zip(ax, (("total", "Weighted Recall@20"), ("clicks", "clicks"), ("carts", "carts"), ("orders", "orders"))):
    v = [r[1][key] for r in rows]
    a.bar(range(len(rows)), v, color=[r[2] for r in rows], width=0.7)
    lo = min(v) - 0.012; a.set_ylim(lo, max(v) + 0.006); a.set_title(title, fontsize=19)
    for i, x in enumerate(v): a.text(i, x + 0.0006, f"{x:.4f}", ha="center", fontsize=12)
    a.set_xticks(range(len(rows))); a.set_xticklabels(["rules\n50 nb.", "rules\n20 nb.", "GBT\n50", "GBT\n150"], fontsize=11)
    a.tick_params(axis="y", labelsize=13)
fig.suptitle("Two-stage recommender: co-visitation candidates re-ranked by Spark MLlib GBT (evaluation week, official evaluator)", fontsize=19)
fig.subplots_adjust(bottom=0.17)
fig.text(0.5, 0.06, "rules = candidate order of the rules (hourly refresh, 50 or 20 neighbours per item); GBT 50 = 50 trees, depth 5; GBT 150 = 150 trees, depth 6", ha="center", fontsize=13)
fig.text(0.5, 0.02, f"Ceiling with the first 50 candidates: {B['ceiling_first_50_candidates_hourly_d50']['total']:.4f}. Axes do not start at zero.", ha="center", fontsize=14)
save(fig, "slides_fig_ranker_recall")

fig, ax = plt.subplots(1, 3, figsize=(16, 9))
for a, t in zip(ax, ("clicks", "carts", "orders")):
    imp = S["models"][f"train_{t}_norm_big"]["feature_importance"][:10][::-1]
    a.barh([x["feature"] for x in imp], [x["importance"] for x in imp], color=C["gbt"])
    a.set_title(f"{t} model", fontsize=19); a.set_xlabel("importance"); a.tick_params(axis="y", labelsize=14)
fig.suptitle("GBT feature importance, 10 largest per model (150 trees, depth 6, normalised features)", fontsize=19)
fig.tight_layout(rect=(0, 0, 1, 0.95)); save(fig, "slides_fig_ranker_importance")

T = S["training_time_by_workers"]["runs"]
if len(T) >= 2:
    fig, ax = plt.subplots(figsize=(16, 9))
    ws = sorted(T, key=int); mean = lambda w, k: sum(r[k] for r in T[w]) / len(T[w])
    for k, lab, col in (("spark_wall_s", "whole Spark job (read, sample, fit, save, hold-out AUC)", C["rule"]), ("fit_s", "GBT fit only", C["gbt"])):
        ax.plot([int(w) for w in ws], [mean(w, k) for w in ws], "o-", color=col, lw=3, ms=12, label=lab)
        for w in ws:
            for r in T[w]: ax.plot(int(w), r[k], "x", color="black", ms=9)
            ax.annotate(f"{mean(w, k):.0f} s (n={len(T[w])})", (int(w), mean(w, k)), textcoords="offset points", xytext=(0, 14), ha="center", fontsize=15)
    ax.set_xticks([int(w) for w in ws]); ax.set_xlabel("n2-standard-2 workers"); ax.set_ylabel("seconds"); ax.set_ylim(0, 1.18 * max(r["spark_wall_s"] for w in ws for r in T[w])); ax.set_xlim(2.6, 5.4); ax.legend(fontsize=15, frameon=False)
    rows_n = T[ws[0]][0]["train_rows"]
    ax.set_title(f"MLlib GBT training time vs workers (orders model, {rows_n / 1e6:.2f} M rows, 50 trees, depth 5); crosses are single runs", fontsize=18, pad=18)
    save(fig, "slides_fig_ranker_training_time")
print("figures written to", OUT)
