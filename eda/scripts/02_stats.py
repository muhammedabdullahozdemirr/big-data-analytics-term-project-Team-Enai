import sys, json, time
import polars as pl, numpy as np
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

PQ, OUT, FIG, TAG = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
lf = pl.scan_parquet(PQ)
R = {}
t0 = time.time()

# basic counts
b = lf.select(pl.len().alias("events"), pl.col("session").n_unique().alias("sessions"),
              pl.col("aid").n_unique().alias("aids"), pl.col("ts").min().alias("ts_min"), pl.col("ts").max().alias("ts_max")).collect(engine="streaming").row(0, named=True)
R["basic"] = {k: int(v) for k, v in b.items()}
R["basic"]["ts_min_iso"] = str(np.datetime64(b["ts_min"], "s")); R["basic"]["ts_max_iso"] = str(np.datetime64(b["ts_max"], "s"))
R["basic"]["span_days"] = round((b["ts_max"] - b["ts_min"]) / 86400, 2)
tc = lf.group_by("type").len().sort("type").collect(engine="streaming")
names = {0: "clicks", 1: "carts", 2: "orders"}
R["types"] = {names[t]: {"count": int(n), "share": round(n / b["events"], 5)} for t, n in tc.iter_rows()}

# session length
sl = lf.group_by("session").len().collect(engine="streaming")["len"]
R["session_len"] = {"mean": round(sl.mean(), 3), "median": float(sl.median()), "p90": float(sl.quantile(0.9)), "p99": float(sl.quantile(0.99)),
                    "max": int(sl.max()), "share_len_1": round((sl == 1).sum() / len(sl), 4), "share_gt_30": round((sl > 30).sum() / len(sl), 4)}
# share of events from sessions longer than 30 (truncation effect)
R["session_len"]["events_beyond_30_share"] = round(float((sl.cast(pl.Int64) - 30).clip(lower_bound=0).sum() / sl.sum()), 4)
fig, ax = plt.subplots(figsize=(7, 4))
bins = np.logspace(0, np.log10(sl.max() + 1), 60)
ax.hist(sl.to_numpy(), bins=bins, color="#4C72B0"); ax.set_xscale("log"); ax.set_yscale("log")
ax.set_xlabel("events per session"); ax.set_ylabel("number of sessions"); ax.set_title(f"Session length distribution ({TAG})")
ax.axvline(30, color="#C44E52", ls="--", lw=1, label="30-event cap"); ax.legend(); fig.tight_layout(); fig.savefig(f"{FIG}/session_length_{TAG}.png", dpi=150); plt.close(fig)
del sl

# item popularity
ip = lf.group_by("aid").len().collect(engine="streaming").sort("len", descending=True)["len"].to_numpy()
cum = np.cumsum(ip); n = len(ip); tot = cum[-1]
def share(frac): return round(float(cum[max(int(n * frac), 1) - 1] / tot), 4)
R["item_pop"] = {"items": int(n), "mean": round(float(ip.mean()), 2), "median": float(np.median(ip)), "p90": float(np.quantile(ip, .9)), "p99": float(np.quantile(ip, .99)),
                 "max": int(ip[0]), "top1pct_share": share(.01), "top5pct_share": share(.05), "top10pct_share": share(.10), "top100_share": round(float(cum[99] / tot), 4),
                 "items_with_le5_events": round(float((ip <= 5).sum() / n), 4)}
fig, ax = plt.subplots(figsize=(7, 4))
ax.loglog(np.arange(1, n + 1), ip, lw=1, color="#4C72B0"); ax.set_xlabel("item rank"); ax.set_ylabel("events per item")
ax.set_title(f"Item popularity, rank-frequency ({TAG})\ntop 1% items = {R['item_pop']['top1pct_share']*100:.1f}% of events")
fig.tight_layout(); fig.savefig(f"{FIG}/item_popularity_loglog_{TAG}.png", dpi=150); plt.close(fig)
del ip, cum

# time profile
daily = lf.select(((pl.col("ts") + 7200) // 86400).alias("d")).group_by("d").len().sort("d").collect(engine="streaming")
hourly = lf.select((pl.col("ts") // 3600).alias("h")).group_by("h").len().sort("h").collect(engine="streaming")
persec = lf.group_by("ts").len().select(pl.col("len").max().alias("mx"), pl.col("len").quantile(.99).alias("p99"), pl.col("len").mean().alias("mean")).collect(engine="streaming").row(0, named=True)
permin = lf.select((pl.col("ts") // 60).alias("m")).group_by("m").len().select(pl.col("len").max()).collect(engine="streaming").item()
span = b["ts_max"] - b["ts_min"] + 1
R["time"] = {"days": int(daily.height), "daily_mean": round(daily["len"].mean(), 1), "daily_max": int(daily["len"].max()), "daily_min": int(daily["len"].min()),
             "hourly_mean": round(hourly["len"].mean(), 1), "hourly_max": int(hourly["len"].max()),
             "eps_mean_over_span": round(b["events"] / span, 2), "eps_peak_hour_avg": round(hourly["len"].max() / 3600, 2), "eps_peak_minute_avg": round(permin / 60, 2),
             "eps_peak_second": int(persec["mx"]), "eps_p99_second": float(persec["p99"]), "eps_mean_nonempty_second": round(persec["mean"], 2)}
R["time"]["daily"] = [{"date": str(np.datetime64(int(d) * 86400, "s"))[:10], "events": int(c)} for d, c in daily.iter_rows()]
hod = lf.select((((pl.col("ts") + 7200) % 86400) // 3600).alias("h")).group_by("h").len().sort("h").collect(engine="streaming")
R["time"]["hour_of_day_cest"] = {int(h): int(c) for h, c in hod.iter_rows()}
fig, axs = plt.subplots(1, 2, figsize=(11, 3.8))
axs[0].bar([x["date"][5:] for x in R["time"]["daily"]], [x["events"] / 1e6 for x in R["time"]["daily"]], color="#4C72B0")
axs[0].set_title(f"Daily events ({TAG})"); axs[0].set_ylabel("events (M)"); axs[0].tick_params(axis="x", rotation=90, labelsize=6)
ht = hourly["h"].to_numpy(); axs[1].plot((ht - ht[0]) / 24, hourly["len"].to_numpy() / 3600, lw=.7, color="#4C72B0")
axs[1].set_title("Hourly average events/second"); axs[1].set_xlabel("day"); axs[1].set_ylabel("events/s")
fig.tight_layout(); fig.savefig(f"{FIG}/time_profile_{TAG}.png", dpi=150); plt.close(fig)

R["elapsed_s"] = round(time.time() - t0, 1)
json.dump(R, open(OUT, "w"), indent=1)
print(json.dumps({k: v for k, v in R.items() if k != "time"}, indent=1)); print({k: v for k, v in R["time"].items() if k not in ("daily", "hour_of_day_cest")})
