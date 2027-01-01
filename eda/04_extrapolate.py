import json, glob, os, sys, numpy as np
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
EDA = sys.argv[1]
import re
runs = sorted([json.load(open(f)) for f in glob.glob(f"{EDA}/covis_train_*.json") if re.search(r"covis_train_\d+\.json$", f)], key=lambda r: r["pct"])
S = json.load(open(f"{EDA}/stats_train.json"))["basic"]["sessions"]
pct = np.array([r["pct"] for r in runs]); sess = np.array([r["sessions"] for r in runs])
raw = np.array([r["raw_pairs"] for r in runs]); dist = np.array([r["distinct_pairs"] for r in runs])
tt = np.array([r["t_total_s"] for r in runs]); mem = np.array([r["peak_rss_mb"] for r in runs])
pps = raw / sess
raw_full = pps.mean() * S
# distinct pairs: power-law fit log(dist) = a + b log(sess)
b, a = np.polyfit(np.log(sess), np.log(dist), 1)
dist_full_fit = np.exp(a) * S ** b
b2 = np.log(dist[-1] / dist[-2]) / np.log(sess[-1] / sess[-2]); dist_full_last = dist[-1] * (S / sess[-1]) ** b2
# time: linear fit on non-spilling runs (pct<=25)
ok = pct <= 25; tb, ta = np.polyfit(sess[ok], tt[ok], 1); t_full_linear = ta + tb * S
R = {"runs": runs, "sessions_full": int(S), "pairs_per_session": round(float(pps.mean()), 2),
     "raw_pairs_full": int(raw_full), "distinct_exponent_fit": round(float(b), 3), "distinct_pairs_full_fit": int(dist_full_fit),
     "distinct_exponent_last2": round(float(b2), 3), "distinct_pairs_full_last2": int(dist_full_last),
     "raw_gb_8B": round(raw_full * 8 / 1e9, 1), "raw_gb_12B": round(raw_full * 12 / 1e9, 1), "raw_gb_24B": round(raw_full * 24 / 1e9, 1),
     "distinct_gb_12B": round(dist_full_fit * 12 / 1e9, 1),
     "t_full_linear_s": round(float(t_full_linear), 0), 
     "slowdown_25_to_50": round(float(tt[-1] / tt[-2]), 1)}
json.dump(R, open(f"{EDA}/covis_extrapolation.json", "w"), indent=1)
print(json.dumps({k: v for k, v in R.items() if k != "runs"}, indent=1))
fig, axs = plt.subplots(1, 3, figsize=(13, 3.8))
axs[0].loglog(pct, raw / 1e6, "o-", label="raw pairs", color="#4C72B0"); axs[0].loglog(pct, dist / 1e6, "s-", label="distinct pairs", color="#DD8452")
axs[0].loglog([100], [raw_full / 1e6], "o", mfc="none", color="#4C72B0"); axs[0].loglog([100], [dist_full_fit / 1e6], "s", mfc="none", color="#DD8452")
axs[0].set_xlabel("sample (% of sessions)"); axs[0].set_ylabel("pairs (M)"); axs[0].set_title("Co-visitation pairs (hollow = extrapolated 100%)"); axs[0].legend()
axs[1].plot(pct, tt, "o-", color="#4C72B0"); axs[1].set_xlabel("sample (%)"); axs[1].set_ylabel("seconds"); axs[1].set_title("Polars single-node wall time")
axs[1].annotate("spill /\nmemory pressure\n(mean of 2 runs)", (pct[-1], tt[-1]), textcoords="offset points", xytext=(-80, -20))
axs[2].plot(pct, mem / 1024, "o-", color="#C44E52"); axs[2].axhline(16, ls="--", color="gray", lw=1); axs[2].text(2, 15.2, "16 GB RAM", color="gray")
axs[2].set_xlabel("sample (%)"); axs[2].set_ylabel("peak RSS (GB)"); axs[2].set_title("Peak memory")
fig.tight_layout(); fig.savefig(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "docs", "figures", "eda", "covis_scaling.png"), dpi=150)
