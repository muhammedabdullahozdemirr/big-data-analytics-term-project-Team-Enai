import duckdb, json, sys, time
PQ, OUT = sys.argv[1], sys.argv[2]
con = duckdb.connect(); con.execute("SET memory_limit='6GB'; SET threads=8; SET preserve_insertion_order=false;")
t0 = time.time(); R = {}
R["basic"] = con.execute(f"""SELECT count(*) events, count(DISTINCT session) sessions, count(DISTINCT aid) aids, min(ts) ts_min, max(ts) ts_max,
   to_timestamp(min(ts))::VARCHAR ts_min_iso, to_timestamp(max(ts))::VARCHAR ts_max_iso FROM '{PQ}'""").fetchdf().iloc[0].to_dict()
R["basic"] = {k: (int(v) if hasattr(v, "item") or isinstance(v, int) else v) for k, v in R["basic"].items()}
ev = R["basic"]["events"]
R["types"] = {r[0]: {"count": int(r[1]), "share": round(r[1] / ev, 5)} for r in con.execute(f"""SELECT CASE type WHEN 0 THEN 'clicks' WHEN 1 THEN 'carts' ELSE 'orders' END t, count(*) c FROM '{PQ}' GROUP BY 1 ORDER BY 1""").fetchall()}
con.execute(f"CREATE TABLE sl AS SELECT session, count(*) n FROM '{PQ}' GROUP BY session")
r = con.execute("""SELECT avg(n), median(n), quantile_cont(n, 0.9), quantile_cont(n, 0.99), max(n),
   sum(CASE WHEN n > 30 THEN 1 ELSE 0 END)::DOUBLE / count(*), sum(greatest(n - 30, 0))::DOUBLE / sum(n), sum(CASE WHEN n = 1 THEN 1 ELSE 0 END) FROM sl""").fetchone()
R["session_len"] = {"mean": round(r[0], 3), "median": r[1], "p90": r[2], "p99": r[3], "max": int(r[4]), "share_gt_30": round(r[5], 4), "events_beyond_30_share": round(r[6], 4), "sessions_len_1": int(r[7])}
con.execute(f"CREATE TABLE ip AS SELECT aid, count(*) n FROM '{PQ}' GROUP BY aid")
r = con.execute("""WITH o AS (SELECT n, row_number() OVER (ORDER BY n DESC) rk, count(*) OVER () tot, sum(n) OVER () s FROM ip)
  SELECT sum(CASE WHEN rk <= greatest(floor(tot*0.01),1) THEN n END)/max(s), sum(CASE WHEN rk <= floor(tot*0.05) THEN n END)/max(s), sum(CASE WHEN rk <= floor(tot*0.10) THEN n END)/max(s),
         sum(CASE WHEN rk <= 100 THEN n END)/max(s), max(n), median(n), quantile_cont(n,0.9), quantile_cont(n,0.99), avg(n), count(*) FROM o""").fetchone()
R["item_pop"] = {"top1pct_share": round(r[0], 4), "top5pct_share": round(r[1], 4), "top10pct_share": round(r[2], 4), "top100_share": round(r[3], 4), "max": int(r[4]), "median": r[5], "p90": r[6], "p99": r[7], "mean": round(r[8], 2), "items": int(r[9])}
d = con.execute(f"SELECT count(*) n_days, avg(c), min(c), max(c) FROM (SELECT (ts+7200)//86400 d, count(*) c FROM '{PQ}' GROUP BY 1)").fetchone()
h = con.execute(f"SELECT avg(c), max(c) FROM (SELECT ts//3600 h, count(*) c FROM '{PQ}' GROUP BY 1)").fetchone()
m = con.execute(f"SELECT max(c) FROM (SELECT ts//60 m, count(*) c FROM '{PQ}' GROUP BY 1)").fetchone()
s = con.execute(f"SELECT max(c), quantile_cont(c, 0.99) FROM (SELECT ts, count(*) c FROM '{PQ}' GROUP BY 1)").fetchone()
span = R["basic"]["ts_max"] - R["basic"]["ts_min"] + 1
R["time"] = {"days": int(d[0]), "daily_mean": round(d[1], 1), "daily_min": int(d[2]), "daily_max": int(d[3]), "hourly_mean": round(h[0], 1), "hourly_max": int(h[1]),
             "eps_mean_over_span": round(ev / span, 2), "eps_peak_hour_avg": round(h[1] / 3600, 2), "eps_peak_minute_avg": round(m[0] / 60, 2), "eps_peak_second": int(s[0]), "eps_p99_second": s[1]}
R["elapsed_s"] = round(time.time() - t0, 1)
json.dump(R, open(OUT, "w"), indent=1, default=float); print(json.dumps(R, indent=1, default=float))
