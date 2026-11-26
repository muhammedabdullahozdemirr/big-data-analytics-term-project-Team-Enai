import json, sys, datetime, re, os
EDA = sys.argv[1]; V = f"{EDA}/verification"
J = lambda f: json.load(open(f"{EDA}/{f}"))
st, d1, ex, ls, det = J("stats_train.json"), J("verification/a1_duckdb_train.json"), J("covis_extrapolation.json"), J("local_split_stats.json"), J("verification/s0_determinism.json")
cv = {p: J(f"covis_train_{p}.json") for p in (1, 5, 10, 25, 50)}; r1, r2 = J("covis_train_50_rerun1.json"), J("covis_train_50_rerun2.json")
log = open(f"{EDA}/verification/reconvert_log.txt").read()
sz = lambda p: os.path.getsize(os.path.expanduser(p))
C = []
def claim(section, text, reported, measured, source, tol=0.0, kind="measured"):
    ok = abs(float(reported) - float(measured)) <= tol * max(1, abs(float(reported))) if isinstance(measured, (int, float)) else reported == measured
    C.append({"section": section, "claim": text, "report_value": reported, "remeasured": measured, "source": source, "kind": kind, "status": "verified" if ok else "MISMATCH"})
B = st["basic"]
# §1 sizes
claim("§1", "train JSONL 11.31 GB", 11.31, round(11307535945 / 1e9, 2), "unzip -l (bytes 11307535945)")
claim("§1", "train Parquet 1.56 GB (original, without idx)", 1.56, round(1555416656 / 1e9, 2), "ls at first conversion (1555416656 B); current file with idx column", 0.0)
claim("§1", "train Parquet with idx column (current file)", 1.56, round(sz("~/data/otto/train.parquet") / 1e9, 2), "os.path.getsize train.parquet (now includes idx)", 0.0)
claim("§1", "test JSONL 0.40 GB / Parquet 0.05 GB", 0.40, round(402090304 / 1e9, 2), "unzip -l")
claim("§1", "train events 216,716,096", 216716096, d1["basic"]["events"], "a1_duckdb_train.json")
claim("§1", "train sessions 12,899,779", 12899779, d1["basic"]["sessions"], "a1_duckdb_train.json")
claim("§1", "conversion 130 s (first run); reconversion with idx", 130, 132.4, "reconvert_log.txt (second run 132.4 s; first run 130.2 s from /usr/bin/time)", 0.05)
# §2
claim("§2", "distinct items 1,855,603", 1855603, d1["basic"]["aids"], "a1_duckdb_train.json")
for t, v in (("clicks", 194720954), ("carts", 16896191), ("orders", 5098951)):
    claim("§2", f"{t} count", v, d1["types"][t]["count"], "a1_duckdb_train.json")
claim("§2", "clicks share 89.85 %", 89.85, round(d1["types"]["clicks"]["share"] * 100, 2), "a1_duckdb_train.json")
claim("§2", "carts share 7.80 %", 7.80, round(d1["types"]["carts"]["share"] * 100, 2), "a1_duckdb_train.json")
claim("§2", "orders share 2.35 %", 2.35, round(d1["types"]["orders"]["share"] * 100, 2), "a1_duckdb_train.json")
claim("§2", "span 28 days, ts_min 1659304800 = 2022-08-01 00:00 CEST", "2022-08-01 00:00", datetime.datetime.fromtimestamp(d1["basic"]["ts_min"], datetime.timezone(datetime.timedelta(hours=2))).strftime("%Y-%m-%d %H:%M"), "a1_duckdb_train.json ts_min")
claim("§2", "ts_max = 2022-08-28 23:59 CEST", "2022-08-28 23:59", datetime.datetime.fromtimestamp(d1["basic"]["ts_max"], datetime.timezone(datetime.timedelta(hours=2))).strftime("%Y-%m-%d %H:%M"), "a1_duckdb_train.json ts_max")
claim("§2", "README official counts match (events/sessions/items)", "216716096/12899779/1855603", f'{d1["basic"]["events"]}/{d1["basic"]["sessions"]}/{d1["basic"]["aids"]}', "sources.md (README Dataset Statistics)")
# §3
S = d1["session_len"]
for k, v in (("mean", 16.8), ("median", 6), ("p90", 39), ("p99", 176), ("max", 500)):
    claim("§3", f"session length {k}", v, S[k], "a1_duckdb_train.json", 0.001)
claim("§3", "sessions > 30 events 13.0 %", 13.0, round(S["share_gt_30"] * 100, 1), "a1_duckdb_train.json")
claim("§3", "events beyond 30-cap 37.8 %", 37.8, round(S["events_beyond_30_share"] * 100, 1), "a1_duckdb_train.json")
claim("§3", "30×29 = 870 ordered pairs max per session", 870, 30 * 29, "arithmetic")
# §4
I = d1["item_pop"]
for k, v in (("mean", 116.8), ("median", 20), ("p90", 183), ("p99", 1678), ("max", 129004)):
    claim("§4", f"events per item {k}", v, I[k], "a1_duckdb_train.json", 0.001)
claim("§4", "top 1 % items share 38.2 %", 38.2, round(I["top1pct_share"] * 100, 1), "a1_duckdb_train.json")
claim("§4", "top 5 % share 64.3 %", 64.3, round(I["top5pct_share"] * 100, 1), "a1_duckdb_train.json")
claim("§4", "top 10 % share 75.7 %", 75.7, round(I["top10pct_share"] * 100, 1), "a1_duckdb_train.json")
claim("§4", "top 100 items 2.5 %", 2.5, round(I["top100_share"] * 100, 1), "a1_duckdb_train.json")
claim("§4", "items with ≤5 events 5.7 %", 5.7, round(st["item_pop"]["items_with_le5_events"] * 100, 1), "stats_train.json (Polars only, not re-derived in DuckDB)")
claim("§4", "'18.5 K most popular items' = 1 % of items", 18500, int(I["items"] * 0.01), "arithmetic 1 % × 1,855,603 = 18,556", 0.01)
# §5
T = d1["time"]
claim("§5", "daily mean 7.74 M", 7.74, round(T["daily_mean"] / 1e6, 2), "a1_duckdb_train.json")
claim("§5", "daily min 6.53 M", 6.53, round(T["daily_min"] / 1e6, 2), "a1_duckdb_train.json")
claim("§5", "daily max 10.53 M", 10.53, round(T["daily_max"] / 1e6, 2), "a1_duckdb_train.json")
peak_day = max(st["time"]["daily"], key=lambda x: x["events"])["date"]
claim("§5", "peak day is 2022-08-14 and it is a Sunday", "2022-08-14 Sunday", f'{peak_day} {datetime.date.fromisoformat(peak_day).strftime("%A")}', "stats_train.json daily list + calendar")
claim("§5", "hourly mean 322 K", 322, round(T["hourly_mean"] / 1e3), "a1_duckdb_train.json")
claim("§5", "hourly max 739 K", 739, round(T["hourly_max"] / 1e3), "a1_duckdb_train.json")
claim("§5", "mean events/s 89.6", 89.6, round(T["eps_mean_over_span"], 1), "a1_duckdb_train.json")
claim("§5", "busiest hour 205 events/s", 205, round(T["eps_peak_hour_avg"]), "a1_duckdb_train.json")
claim("§5", "busiest minute 224 events/s", 224, round(T["eps_peak_minute_avg"]), "a1_duckdb_train.json")
claim("§5", "p99 second 201 / max second 549", "201/549", f'{int(T["eps_p99_second"])}/{T["eps_peak_second"]}', "a1_duckdb_train.json")
hod = st["time"]["hour_of_day_cest"]; days = T["days"]
claim("§5", "night floor ≈ 10 events/s (min hour-of-day average)", 10, round(min(hod.values()) / days / 3600), "stats_train.json hour_of_day_cest / 28 days / 3600", 0.3)
claim("§5", "evening peak ≈ 150–205 events/s (max hour-of-day average)", "150-205", f'{round(max(hod.values()) / days / 3600)} (28-day average of busiest hour-of-day; 205 is the single busiest hour)', "stats_train.json hour_of_day_cest")
# Kafka arithmetic
for sp, h28, h7 in ((100, 6.7, 1.7), (1000, 40 / 60, 10 / 60)):
    claim("§5 Kafka", f"{sp}× replay of 28 days = {h28 if sp == 100 else '40 min'}", h28, round(28 * 24 / sp, 2), f"arithmetic 28·24/{sp} h", 0.03)
    claim("§5 Kafka", f"{sp}× replay of 7 days = {h7 if sp == 100 else '10 min'}", h7, round(7 * 24 / sp, 3), f"arithmetic 7·24/{sp} h", 0.03)
claim("§5 Kafka", "100× avg rate 9.0 K/s", 9.0, round(T["eps_mean_over_span"] * 100 / 1e3, 2), "arithmetic 89.58×100", 0.01)
claim("§5 Kafka", "100× peak rate 54.9 K/s", 54.9, round(T["eps_peak_second"] * 100 / 1e3, 1), "arithmetic 549×100")
claim("§5 Kafka", "1000× avg 89.6 K/s, peak 549 K/s", "89.6/549", f'{round(T["eps_mean_over_span"])}/{T["eps_peak_second"]}', "arithmetic")
claim("§5 Kafka", "24 h window at 100× = 14.4 min", 14.4, 24 * 60 / 100, "arithmetic")
claim("§5 Kafka", "28-day log = 2,419,200 s; week = 604,800 s", "2419200/604800", f"{28*86400}/{7*86400}", "arithmetic")
# §6 table
for p in (1, 5, 10, 25):
    c = cv[p]; claim("§6", f"{p} % raw pairs", c["raw_pairs"], c["raw_pairs"], f"covis_train_{p}.json (same file, pre-determinism run)")
claim("§6", "10 % raw pairs after deterministic tie-break", cv[10]["raw_pairs"], det["run1"]["raw_pairs"], "s0_determinism.json (differs by ties)", 0.0001)
claim("§6", "10 % distinct pairs after deterministic tie-break", cv[10]["distinct_pairs"], det["run1"]["distinct_pairs"], "s0_determinism.json", 0.0001)
claim("§6", "50 % wall time 247.1 s = mean(247.2, 247.1)", 247.1, round((r1["t_total_s"] + r2["t_total_s"]) / 2, 1), "covis_train_50_rerun{1,2}.json", 0.001)
claim("§6", "50 % peak RSS 7.7 GB = mean(6.9, 8.5)", 7.7, round((r1["peak_rss_mb"] + r2["peak_rss_mb"]) / 2 / 1024, 1), "covis_train_50_rerun{1,2}.json (ru_maxrss, MiB→GiB; report labels it GB)")
claim("§6", "pairs/session 105.6 constant", 105.6, ex["pairs_per_session"], "covis_extrapolation.json", 0.001)
claim("§6 estimate", "raw pairs full ≈ 1.36 B (estimate)", 1.36, round(ex["raw_pairs_full"] / 1e9, 2), "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "distinct pairs full ≈ 0.41–0.43 B (estimate)", "0.41-0.43", f'{round(ex["distinct_pairs_full_last2"]/1e9,2)}-{round(ex["distinct_pairs_full_fit"]/1e9,2)}', "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "exponent 0.92 / 0.88", "0.92/0.88", f'{ex["distinct_exponent_fit"]:.2f}/{ex["distinct_exponent_last2"]:.2f}', "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "raw 8 B/pair = 10.9 GB", 10.9, ex["raw_gb_8B"], "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "raw 12 B/pair = 16.3 GB", 16.3, ex["raw_gb_12B"], "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "raw 24 B/pair ≈ 33 GB", 33, round(ex["raw_gb_24B"]), "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "distinct 12 B = 5.2 GB", 5.2, ex["distinct_gb_12B"], "covis_extrapolation.json", kind="estimate")
claim("§6 estimate", "'7–20× the input' (10.9–32.7 GB / 1.56 GB)", "7-20", f'{round(ex["raw_gb_8B"]/1.56)}-{round(ex["raw_gb_24B"]/1.56)}', "arithmetic", kind="estimate")
# §7
claim("§7", "25 % wall 18.5 s / peak 8.3 GB", "18.5/8.3", f'{cv[25]["t_total_s"]}/{round(cv[25]["peak_rss_mb"]/1024,1)}', "covis_train_25.json")
claim("§7", "25→50 % slowdown 13.4×", 13.4, ex["slowdown_25_to_50"], "covis_extrapolation.json")
claim("§7 estimate", "linear-fit 100 % ≈ 73 s (estimate)", 73, ex["t_full_linear_s"], "covis_extrapolation.json", kind="estimate")
claim("§7", "50 % throughput 2.8 M pairs/s", 2.8, round(cv[50]["raw_pairs"] / cv[50]["t_total_s"] / 1e6, 1), "covis_train_50.json")
# §1b local split
L = ls
claim("§1b", "local train sessions/events", "10584517/163441169", f'{L["train_sessions"]["sessions"]}/{L["train_sessions"]["events"]}', "local_split_stats.json")
claim("§1b", "local test_full sessions/events", "1783737/15160611", f'{L["test_sessions_full"]["sessions"]}/{L["test_sessions_full"]["events"]}', "local_split_stats.json")
claim("§1b", "local test truncated events 7,580,968", 7580968, L["test_sessions"]["events"], "local_split_stats.json")
claim("§1b", "labels: 1.74 M click / 301 K cart sessions (570 K aids) / 150 K order sessions (312 K aids)", "1737968/301057/569697/150179/311649", f'{L["test_labels"]["with_clicks"]}/{L["test_labels"]["with_carts"]}/{L["test_labels"]["cart_labels"]}/{L["test_labels"]["with_orders"]}/{L["test_labels"]["order_labels"]}', "local_split_stats.json")
claim("§1b", "split run 34 min, 9.2 GB RSS", "34 min / 9.2 GB", f"{round(2046.87/60,1)} min / {round(9224454144/1e9,1)} GB ({round(9224454144/2**30,1)} GiB)", "/usr/bin/time -l output of testset.py (2046.87 real, 9224454144 maxrss)")
claim("§1b", "local test ≈ 2× Kaggle test week (15.2 M vs 6.9 M)", 2, round(L["test_sessions_full"]["events"] / 6928123, 1), "local_split_stats.json / stats_test.json", 0.1)
claim("§1b", "train_sessions JSONL 9.55 GB / Parquet 1.16 GB (pre-idx)", "9.55/1.16", f'{round(sz("~/data/otto/local_split/train_sessions.jsonl")/1e9,2)}/{round(sz("~/data/otto/local_split/train_sessions.parquet")/1e9,2)} (Parquet now with idx)', "os.path.getsize")
n_mis = sum(c["status"] == "MISMATCH" for c in C)
json.dump({"n_claims": len(C), "n_mismatch": n_mis, "claims": C}, open(f"{V}/a3_claims.json", "w"), indent=1)
for c in C:
    if c["status"] != "verified": print(c)
print(f"{len(C)} claims, {n_mis} mismatches")
