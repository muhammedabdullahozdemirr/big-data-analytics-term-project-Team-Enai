import argparse, json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE)); RES = os.path.join(ROOT, "results", "freshness")
ap = argparse.ArgumentParser()
ap.add_argument("--out", default=os.path.join(RES, "final_system.json"))
ap.add_argument("--fig-dir", default=os.path.join(ROOT, "_local", "report", "final"))
a = ap.parse_args()

TYPES = ("clicks", "carts", "orders", "total")
DAYS = [str(d) for d in range(7)]
load = lambda f: json.load(open(os.path.join(RES, f)))
r5 = lambda v: round(v, 5)


def rec(x):
    x = x.get("recall20", x)
    return {t: x[t] for t in TYPES}


def system(label, source, whole, by_day, leak=None, note=None):
    s = {"label": label, "source": source, "recall20": rec(whole), "by_day": {d: rec(by_day[d]) for d in DAYS}}
    if leak is not None:
        assert leak["violations"] == 0
        s["leakage_check"] = leak
    if note:
        s["note"] = note
    return s


st, hr, typed, i11 = load("full_static_100pct.json"), load("full_hourly_100pct.json"), load("final_typed_hourly_100pct.json"), load("i11_typed_matrices_100pct.json")
assert st["matrix_sample"] == hr["matrix_sample"] == typed["matrix_sample"] == "session % 100 < 100" and typed["interval_s"] == hr["interval_s"] == 3600
fx = i11["fixed_rule_beta_1"]
S = {"count_static": system("Count matrix, static", "full_static_100pct.json", st, st["by_day"], st["leakage_check"]),
     "count_hourly": system("Count matrix, hourly", "full_hourly_100pct.json", hr, hr["by_day"], hr["leakage_check"]),
     "typed_static_sliding": system("Typed matrices, static", "final_typed_hourly_100pct.json (static)", typed["static"], typed["static"]["by_day"], typed["leakage_check"]["static"],
                                    "sliding-rule matrices; same matrices as the final system, so this is the static baseline of the final system"),
     "typed_static_batch": system("Typed matrices, static (batch-rule cluster matrices)", "i11_typed_matrices_100pct.json (fixed_rule_beta_1)", fx, fx["by_day"],
                                  note="batch-rule top-k from the cluster run; kept for reference, not the baseline of the final system"),
     "final_typed_hourly": system("Final: typed matrices, hourly", "final_typed_hourly_100pct.json (fresh)", typed["fresh"], typed["fresh"]["by_day"], typed["leakage_check"]["fresh"])}
ORDER = ("count_static", "count_hourly", "typed_static_sliding", "final_typed_hourly")


def gain(x, y):
    return {"recall20": {t: r5(S[x]["recall20"][t] - S[y]["recall20"][t]) for t in TYPES},
            "by_day_total": {d: r5(S[x]["by_day"][d]["total"] - S[y]["by_day"][d]["total"]) for d in DAYS}}


R = {"what": "final system (type-specific matrices + hourly refresh) against its parts; weighted Recall@20 and per-type Recall@20, whole test week and by test day",
     "metric": "official OTTO evaluator, Recall@20, total = 0.1 clicks + 0.3 carts + 0.6 orders; all 1,783,737 test sessions, matrices from 100% of local-train, sliding pair rule",
     "computed": "nothing new is computed here; every number is read from the source JSON named in each system",
     "eval_sessions": typed["eval_sessions"], "figure_systems": list(ORDER), "systems": S,
     "gains_of_final_system": {"vs_typed_static_sliding": gain("final_typed_hourly", "typed_static_sliding"), "vs_count_hourly": gain("final_typed_hourly", "count_hourly"),
                               "vs_count_static": gain("final_typed_hourly", "count_static"), "vs_typed_static_batch": gain("final_typed_hourly", "typed_static_batch")}}
os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
json.dump(R, open(a.out, "w"), indent=1)

STYLE = {"count_static": ("Count, static", "#666666", "o", "--"), "count_hourly": ("Count, hourly", "#0072B2", "s", "-"),
         "typed_static_sliding": ("Typed, static", "#009E73", "D", "--"), "final_typed_hourly": ("Typed, hourly (final)", "#D55E00", "^", "-")}
plt.rcParams.update({"font.family": "sans-serif", "font.size": 16, "axes.labelsize": 18, "xtick.labelsize": 16, "ytick.labelsize": 16, "legend.fontsize": 16,
                     "axes.titlesize": 18, "axes.linewidth": 1.0, "pdf.fonttype": 42, "axes.spines.top": False, "axes.spines.right": False})
fig, ax = plt.subplots(1, 2, figsize=(13.33, 7.5), constrained_layout=True, gridspec_kw={"width_ratios": [1.15, 1]})
x = list(range(7))
for k in ORDER:
    label, col, mk, ls = STYLE[k]
    ax[0].plot(x, [S[k]["by_day"][d]["total"] for d in DAYS], color=col, marker=mk, ms=9, lw=2.6, ls=ls, label=f"{label}: {S[k]['recall20']['total']:.4f}")
ax[0].set_xlabel("Day of test week"); ax[0].set_ylabel("Weighted Recall@20"); ax[0].set_xticks(x)
ax[0].grid(axis="y", color="#dddddd", lw=0.8); ax[0].set_axisbelow(True)
ax[0].set_title("By test day")
w = 0.26
for i, k in enumerate(ORDER[1:]):
    label, col, _, _ = STYLE[k]
    g = [1000 * (S[k]["recall20"][t] - S["count_static"]["recall20"][t]) for t in TYPES]
    bars = ax[1].bar([j + (i - 1) * w for j in range(4)], g, w, color=col, label="_")
    for b, v in zip(bars, g):
        ax[1].annotate(f"{v:+.1f}", (b.get_x() + b.get_width() / 2, v), xytext=(0, 4 if v >= 0 else -16), textcoords="offset points", ha="center", fontsize=14)
ax[1].axhline(0, color="#666666", lw=1.2)
ax[1].set_xticks(range(4)); ax[1].set_xticklabels(["Clicks", "Carts", "Orders", "Weighted"])
ax[1].set_ylabel(r"Recall@20 gain over count, static ($\times10^{-3}$)")
ax[1].grid(axis="y", color="#dddddd", lw=0.8); ax[1].set_axisbelow(True)
ax[1].set_title("Whole week, by event type")
fig.legend(*ax[0].get_legend_handles_labels(), loc="outside upper center", ncol=2, frameon=False, title="System: weighted Recall@20, whole week")
os.makedirs(a.fig_dir, exist_ok=True)
for ext in ("pdf", "png"):
    fig.savefig(os.path.join(a.fig_dir, f"fig_final_system.{ext}"), dpi=144)
print(os.path.abspath(a.out))
for k in S:
    print(k, S[k]["recall20"])
print({k: v["recall20"] for k, v in R["gains_of_final_system"].items()})
