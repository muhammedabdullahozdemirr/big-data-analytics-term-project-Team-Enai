import json, os, sys, re, glob
import numpy as np, polars as pl
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm

TP = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); EDA = f"{TP}/results/eda"; OUT = os.environ.get("FIG_OUT", f"{TP}/_local/proposal_figures"); DATA = os.path.expanduser("~/data/otto")
os.makedirs(OUT, exist_ok=True)
PROV = []
def src(label, value, file):
    PROV.append((label, value, file)); print(f"  {label:<48} {str(value):<22} <- {file}")
    return value
J = lambda p: json.load(open(p))

fonts = {f.name for f in fm.fontManager.ttflist}
serif = "cmr10" if "cmr10" in fonts else "DejaVu Serif"
plt.rcParams.update({"font.family": "serif", "font.serif": [serif], "mathtext.fontset": "cm" if serif == "cmr10" else "dejavuserif",
    "axes.formatter.use_mathtext": True, "axes.unicode_minus": False, "pdf.fonttype": 42, "ps.fonttype": 42,
    "font.size": 8.5, "axes.labelsize": 8.5, "axes.titlesize": 8.5, "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 8,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "0.85", "grid.linewidth": 0.5, "grid.linestyle": "-",
    "axes.axisbelow": True, "lines.linewidth": 1.0, "lines.markersize": 4.5, "legend.frameon": False, "savefig.dpi": 300, "figure.dpi": 100})
OI = {"blue": "#0072B2", "orange": "#E69F00", "green": "#009E73", "verm": "#D55E00", "sky": "#56B4E9", "purple": "#CC79A7", "yellow": "#F0E442", "black": "#000000"}
print(f"font: {serif}")
def panel(ax, s): ax.text(-0.14, 1.02, s, transform=ax.transAxes, fontsize=9, fontweight="bold", va="bottom", ha="left")
def save(fig, name):
    fig.savefig(f"{OUT}/{name}.pdf"); fig.savefig(f"{OUT}/{name}.png", dpi=300); plt.close(fig); print(f"wrote {OUT}/{name}.pdf/.png")

# ---------- Figure A: prelim ----------
print("\n[Figure A: prelim]  definition: wall time of a run WITHOUT output write (process start + read + pair count); Spark incl. JVM start")
pol_p = [1, 5, 10, 25, 50]
t_pol = [src(f"Polars wall time {p}%", J(f"{EDA}/covis_train_{p}.json")["t_total_s"], f"results/eda/covis_train_{p}.json (no output write)") for p in [1, 5, 10, 25]]
t50 = [src(f"Polars wall time 50% rerun{i}", J(f"{EDA}/covis_train_50_rerun{i}.json")["t_total_s"], f"results/eda/covis_train_50_rerun{i}.json (no output write)") for i in (1, 2)]
t_pol.append(src("Polars 50% mean", round(float(np.mean(t50)), 1), "mean of the two reruns"))
pd_p = [1, 5, 10]
t_pd = [src(f"pandas compute time {p}% (before Parquet write)", J(f"{EDA}/pilots/xo_pandas_{p}pct.json")["t_compute_s"], f"results/eda/pilots/xo_pandas_{p}pct.json t_compute_s") for p in pd_p]
sp_p = [10, 25, 50, 100]; t_sp = []
r10 = [src(f"Spark local[8] 10% wall rep{i}", J(f"{EDA}/pilots/b2_local8_rep{i}.json")["t_total_s"], f"results/eda/pilots/b2_local8_rep{i}.json (no output write)") for i in (1, 2)]
t_sp.append(src("Spark local[8] 10% mean", round(float(np.mean(r10)), 1), "mean of the two reps"))
for p in (25, 50):
    j = J(f"{EDA}/pilots/xo_spark_{p}pct_rep1.json")
    t_sp.append(src(f"Spark local[8] {p}% wall (rep1, no output write)", j["t_total_s"], f"results/eda/pilots/xo_spark_{p}pct_rep1.json (rep2 excluded: includes Parquet write)"))
    src(f"  Spark local[8] {p}% compute only (excl. JVM start)", j["t_compute_s"], f"results/eda/pilots/xo_spark_{p}pct_rep1.json t_compute_s")
j = J(f"{EDA}/pilots/xo_spark_100pct_rep1.json")
t_sp.append(src("Spark local[8] 100% wall (no output write: run had no --out)", j["t_total_s"], "results/eda/pilots/xo_spark_100pct_rep1.json"))
src("  Spark local[8] 100% compute only (excl. JVM start)", j["t_compute_s"], "results/eda/pilots/xo_spark_100pct_rep1.json t_compute_s")

threads = [1, 2, 4, 8]; sp_runs = {}
for n in threads:
    sp_runs[n] = [src(f"Spark local[{n}] wall rep{i}", J(f"{EDA}/pilots/b2_local{n}_rep{i}.json")["t_total_s"], f"results/eda/pilots/b2_local{n}_rep{i}.json") for i in (1, 2)]
sp_mean = {n: float(np.mean(v)) for n, v in sp_runs.items()}
speedup = {n: sp_mean[1] / sp_mean[n] for n in threads}
for n in threads: src(f"Spark local[{n}] mean wall / speed-up", f"{sp_mean[n]:.1f} s / {speedup[n]:.2f}x", "computed from the two reps")

fig, (a, b) = plt.subplots(1, 2, figsize=(6.5, 2.7))
a.plot(pd_p, t_pd, "-s", color=OI["orange"], label="pandas (1 thread)")
a.plot(pol_p, t_pol, "-o", color=OI["blue"], label="Polars (streaming)")
a.plot([50, 50], t50, ".", color=OI["blue"], ms=3)
a.plot(sp_p, t_sp, "-^", color=OI["verm"], label="Spark local[8]")
a.set_yscale("log"); a.set_xscale("log"); a.set_xticks([1, 5, 10, 25, 50, 100]); a.set_xticklabels(["1", "5", "10", "25", "50", "100"]); a.set_xlim(0.8, 130)
a.set_ylim(1, 400); a.set_yticks([1, 10, 100]); a.set_yticklabels(["1", "10", "100"])
a.set_xlabel("session sample (%)"); a.set_ylabel("wall time (s), no output write")
a.annotate(f"{t_pol[-1]:.0f} s", xy=(50, t_pol[-1]), xytext=(-4, 5), textcoords="offset points", fontsize=7.5, ha="right", color=OI["blue"])
a.annotate(f"{t_sp[-1]:.0f} s", xy=(100, t_sp[-1]), xytext=(0, -11), textcoords="offset points", fontsize=7.5, ha="center", color=OI["verm"])
a.annotate(f"{t_sp[2]:.0f} s", xy=(50, t_sp[2]), xytext=(5, -9), textcoords="offset points", fontsize=7.5, ha="left", color=OI["verm"])
a.legend(loc="upper left", handlelength=2.0); panel(a, "(a)")

b.plot(threads, threads, "--", color="0.5", lw=0.9, label="ideal")
b.plot(threads, [speedup[n] for n in threads], "-o", color=OI["verm"], label="measured (mean of 2)")
for n in threads:
    b.plot([n, n], [sp_mean[1] / v for v in sp_runs[n]], ".", color=OI["verm"], ms=3, alpha=0.7)
    b.annotate(f"{sp_mean[n]:.1f} s", xy=(n, speedup[n]), xytext=(5, -11), textcoords="offset points", fontsize=7.5, ha="left")
b.set_xlabel("Spark local[n] threads"); b.set_ylabel("speed-up vs. local[1]"); b.set_xticks(threads); b.set_yticks(threads); b.set_xlim(0.5, 8.8); b.set_ylim(0, 8.5)
b.legend(loc="upper left"); panel(b, "(b)")
fig.tight_layout(w_pad=2.0); save(fig, "prelim")

# ---------- Figure B: item popularity (from train.parquet) ----------
print("\n[Figure B: item_popularity]")
pq = f"{DATA}/train.parquet"
cnt = pl.scan_parquet(pq).group_by("aid").len().collect(engine="streaming")["len"].sort(descending=True).to_numpy()
n_items = src("distinct items", int(len(cnt)), pq); n_events = src("total events", int(cnt.sum()), pq)
src("max events per item (rank 1)", int(cnt[0]), pq)
cum = np.cumsum(cnt) / cnt.sum(); frac = np.arange(1, n_items + 1) / n_items * 100
def share_at(p):
    k = max(int(np.floor(n_items * p / 100)), 1); return float(cum[k - 1]) * 100, k
s1, k1 = share_at(1); s10, k10 = share_at(10)
src("top 1% items -> event share (%)", round(s1, 2), f"{pq} ({k1:,} items)"); src("top 10% items -> event share (%)", round(s10, 2), f"{pq} ({k10:,} items)")
ver = J(f"{EDA}/verification/a1_duckdb_train.json")["item_pop"]
v1, v10 = src("verification top1pct_share (%)", ver["top1pct_share"] * 100, "results/eda/verification/a1_duckdb_train.json"), src("verification top10pct_share (%)", ver["top10pct_share"] * 100, "results/eda/verification/a1_duckdb_train.json")
print(f"  consistency with verification: top1 {'OK' if abs(s1 - v1) < 0.05 else 'DIFFERS'}, top10 {'OK' if abs(s10 - v10) < 0.05 else 'DIFFERS'}")

fig, (a, b) = plt.subplots(1, 2, figsize=(6.5, 2.7))
rank = np.arange(1, n_items + 1); step = max(1, n_items // 20000)
idx = np.unique(np.concatenate([np.arange(0, 1000), np.arange(1000, n_items, step), [n_items - 1]]))
a.loglog(rank[idx], cnt[idx], color=OI["blue"], lw=1.0)
a.set_xlabel("item rank"); a.set_ylabel("events per item"); a.set_xlim(0.8, n_items * 1.5); panel(a, "(a)")
m = frac >= 0.01; b.semilogx(frac[m][::step], cum[m][::step] * 100, color=OI["blue"], lw=1.0)
for p, s, c in ((1, s1, OI["verm"]), (10, s10, OI["green"])):
    b.plot([p], [s], "o", color=c, ms=5, zorder=5); b.vlines(p, 0, s, colors=c, linestyles=":", lw=0.8); b.hlines(s, 0.01, p, colors=c, linestyles=":", lw=0.8)
    b.text(0.012, s + 1.5, f"top {p}% of items\n= {s:.1f}% of events", fontsize=8, ha="left", va="bottom", color=c, linespacing=1.1)
b.set_xlabel("most popular items (% of catalogue, log scale)"); b.set_ylabel("cumulative share of events (%)")
b.set_xlim(0.01, 100); b.set_ylim(0, 102); b.set_xticks([0.01, 0.1, 1, 10, 100]); b.set_xticklabels(["0.01", "0.1", "1", "10", "100"]); panel(b, "(b)")
fig.tight_layout(w_pad=2.0); save(fig, "item_popularity")

# ---------- D: pipeline.pdf number check ----------
print("\n[pipeline.pdf consistency check]")
ref = {"JSONL GB": round(os.path.getsize(f"{DATA}/train.jsonl") / 1e9, 2) if os.path.exists(f"{DATA}/train.jsonl") else None,
       "Parquet GB": round(os.path.getsize(pq) / 1e9, 2), "raw pairs full (B, estimate)": round(J(f"{EDA}/covis_extrapolation.json")["raw_pairs_full"] / 1e9, 2),
       "top-k neighbours": J(f"{EDA}/pilots/c_quality_20pct.json")["topk_neighbours"],
       "replay speeds": [J(f"{EDA}/pilots/d1_producer_10x.json")["speed"], J(f"{EDA}/pilots/d1_producer_100x.json")["speed"]]}
for k, v in ref.items(): src(f"pipeline ref: {k}", v, {"JSONL GB": "~/data/otto/train.jsonl size", "Parquet GB": pq + " size", "raw pairs full (B, estimate)": "results/eda/covis_extrapolation.json", "top-k neighbours": "results/eda/pilots/c_quality_20pct.json", "replay speeds": "results/eda/pilots/d1_producer_{10x,100x}.json"}[k])
try:
    import pypdf; txt = " ".join(pg.extract_text() for pg in pypdf.PdfReader(f"{OUT}/pipeline.pdf").pages)
    print("  pipeline.pdf text:", re.sub(r"\s+", " ", txt)[:600])
    found = {"11.3 GB": "11.3" in txt, "1.6 GB": "1.6" in txt, "1.36 B pairs": "1.36" in txt, "Top-20": bool(re.search(r"[Tt]op-?\s?20", txt)), "10x/100x": ("10" in txt and "100" in txt)}
    print("  strings present in pipeline.pdf:", found)
except Exception as e:
    print("  could not read pipeline.pdf:", e)

print("\n[all numbers shown in figures]")
for l, v, f in PROV: print(f"{l} | {v} | {f}")
