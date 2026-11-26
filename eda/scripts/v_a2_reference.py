import sys, json, random, time
import polars as pl
PQ, OUTDIR, N, SEED = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
MAX_EVENTS, WINDOW = 30, 24 * 3600
random.seed(SEED)
all_sessions = pl.scan_parquet(PQ).select("session").unique().collect(engine="streaming")["session"].to_list()
chosen = sorted(random.sample(all_sessions, N))
df = pl.scan_parquet(PQ).filter(pl.col("session").is_in(chosen)).collect(engine="streaming")
sub = f"{OUTDIR}/a2_subset.parquet"; df.write_parquet(sub)

# reference: pure python
t0 = time.time()
by = {}
for s, a, ts, _, idx in df.select("session", "aid", "ts", "type", "idx").iter_rows():
    by.setdefault(s, []).append((ts, idx, a))
ref = {}; raw = 0
for s, evs in by.items():
    evs.sort(key=lambda e: (e[0], e[1]))
    last = evs[-MAX_EVENTS:]
    for i in range(len(last)):
        for j in range(len(last)):
            if i == j: continue
            ta, _, a = last[i]; tb, _, b = last[j]
            if a != b and abs(ta - tb) <= WINDOW:
                raw += 1; ref[(a, b)] = ref.get((a, b), 0) + 1
t_ref = time.time() - t0

# polars path: same code as 03_covis.py (shared rule), applied to the same subset
lf = pl.scan_parquet(sub)
last = (lf.sort(["session", "ts", "idx"], descending=[False, True, True], maintain_order=True)
          .with_columns(pl.int_range(pl.len()).over("session").alias("r")).filter(pl.col("r") < MAX_EVENTS).drop("r"))
pairs = (last.join(last, on="session", suffix="_b")
             .filter((pl.col("aid") != pl.col("aid_b")) & ((pl.col("ts") - pl.col("ts_b")).abs() <= WINDOW)).select("aid", "aid_b"))
praw = pairs.select(pl.len()).collect().item()
pagg = pairs.group_by("aid", "aid_b").len().collect()
pol = {(a, b): c for a, b, c in pagg.iter_rows()}

only_ref = [k for k in ref if k not in pol]; only_pol = [k for k in pol if k not in ref]
diff_cnt = [(k, ref[k], pol[k]) for k in ref if k in pol and ref[k] != pol[k]]
ex = sorted(ref.items())[:5]
R = {"sessions": N, "seed": SEED, "events": df.height, "ref_raw": raw, "polars_raw": int(praw), "ref_distinct": len(ref), "polars_distinct": len(pol),
     "pairs_only_in_reference": len(only_ref), "pairs_only_in_polars": len(only_pol), "pairs_with_different_count": len(diff_cnt),
     "identical": raw == praw and len(only_ref) == 0 and len(only_pol) == 0 and len(diff_cnt) == 0,
     "example_pairs_ref": [{"aid_a": a, "aid_b": b, "count": c} for (a, b), c in ex], "example_pairs_polars": [{"aid_a": a, "aid_b": b, "count": pol.get((a, b))} for (a, b), _ in ex],
     "t_reference_s": round(t_ref, 2), "examples_of_mismatch": [str(x) for x in (only_ref[:3] + only_pol[:3] + diff_cnt[:3])]}
json.dump(R, open(f"{OUTDIR}/a2_reference_check.json", "w"), indent=1); print(json.dumps(R, indent=1))
