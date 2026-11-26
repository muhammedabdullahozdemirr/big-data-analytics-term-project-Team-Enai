# Crossover and pandas baseline — co-visitation (last 30 events by (ts, idx), 24 h window, ordered pairs)

All numbers are read from JSON outputs in `eda/` and `eda/pilots/` by `scripts/write_crossover_md.py`. Machine: M2 Pro 16 GB, other applications closed. Spark settings as in B2: local[8], driver 8g, 64 shuffle partitions, AQE off, PySpark 4.2.0 / OpenJDK 17. Polars times are the existing measurements (`covis_train_*.json`, 50 % = mean of two reruns); pandas = single-threaded in-memory (`pandas_covis.py`, limits 12 GB RSS / 600 s). Output match = order-independent fingerprint (rows, Σcount, Σhash(aid, aid_b, count)) of each engine's pair table vs the Polars table (`xo_fp_*.json`).

| motor | örneklem | süre (s) | tepe bellek (GiB) | spill | çıktı eşleşmesi (Polars ile) |
|---|---|---|---|---|---|
| pandas | 1 % | 2.7 compute, excl. Parquet write (3.0 incl. write; load 0.6, cap 1.2, join 2.0) | 1.92 | n/a (in-memory, completed) | identical = True (6,103,496 rows, Σ 13,585,920) |
| pandas | 5 % | 13.1 compute, excl. Parquet write (14.5 incl. write; load 0.3, cap 3.9, join 8.4) | 5.94 | n/a (in-memory, completed) | identical = True (28,039,358 rows, Σ 68,166,568) |
| pandas | 10 % | 33.7 compute, excl. Parquet write (36.3 incl. write; load 0.5, cap 9.5, join 23.5) | 7.66 | n/a (in-memory, completed) | identical = True (53,012,922 rows, Σ 136,420,196) |
| Polars | 1 % | 1.3 | 1.3 | streaming engine (not instrumented) | reference |
| Polars | 5 % | 3.3 | 2.9 | streaming engine (not instrumented) | reference |
| Polars | 10 % | 6.6 | 3.3 | streaming engine (not instrumented) | reference |
| Polars | 25 % | 18.5 | 8.1 | streaming engine (not instrumented) | reference |
| Polars | 50 % | 247.1 (runs 247.2 / 247.1) | 7.5 | streaming engine spills (not instrumented) | reference |
| Spark local[8] | 25 % | 35.2 / 38.6 (rep2 incl. Parquet write; startup 7.1 s) | JVM 7.66 / 7.86 | shuffle write 2.709 GB, read 3.262 GB; memory spilled 0.0 / 0.0 GB, disk spilled 0.0 / 0.0 GB | identical = True (120,723,432 rows, Σ 340,473,688) |
| Spark local[8] | 50 % | 80.6 / 88.6 (rep2 incl. Parquet write; startup 4.4 s) | JVM 8.32 / 8.4 | shuffle write 4.998 GB, read 6.101 GB; memory spilled 42.2 / 41.9 GB, disk spilled 4.308 / 4.212 GB | identical = True (222,003,718 rows, Σ 680,728,350) |
| Spark local[8] | 100 % (1 run, optional) | 189.8 (completed, wrapper elapsed 192.5 s) | JVM 8.36 | shuffle write 9.645 GB, read 11.845 GB; memory spilled 133.0 GB, disk spilled 18.159 GB | no Polars reference at 100 %; raw 1,360,138,462 / distinct 403,500,606 |

## Spark vs Polars side by side

| örneklem | Polars (s) | Spark local[8] (s, mean of 2) | Spark / Polars |
|---|---|---|---|
| 25 % | 18.5 | 36.9 | 1.99× |
| 50 % | 247.1 | 84.6 | 0.34× |
| 100 % | not run (projected > RAM) | 189.8 | – |

Full-data check against the extrapolation in report.md: measured raw pairs 1,360,138,462 vs estimate 1,361,892,985 (99.87 %); measured distinct pairs 403,500,606 vs estimates 408,253,373–430,386,018; measured shuffle write 9.645 GB vs 8 B/pair bound 10.9 GB.

## Summary

At 25 % Spark local[8] is slower than Polars (36.9 s vs 18.5 s, no spill), but at 50 % the crossover has happened: Spark finishes in 84.6 s while Polars needs 247.1 s, because Spark spills to disk in a controlled way (4.308 GB) whereas Polars' streaming engine degrades sharply. Spark then completed the full data set on the same laptop in 189.8 s (1,360,138,462 raw / 403,500,606 distinct pairs, 9.645 GB shuffle write, 18.159 GB disk spill), which confirms the 1.36 B-pair estimate and the ~11 GB shuffle estimate, and replaces the 'does not fit on one node' claim with 'fits only with disk spill and a shuffle-aware engine'. The pandas baseline completes 1/5/10 % in 2.7/13.1/33.7 s (compute only) with 7.66 GiB at 10 % (≈ 5.1× slower than Polars and ≈ 2.3× its memory); extrapolating its memory linearly, 25 % would exceed the 12 GB limit, so pandas was not pushed further. All engines produce identical pair tables under the deterministic (ts, idx) rule.

Surprises: (1) Spark local[8] beat Polars at 50 % and handled 100 % in about 3 minutes, contrary to the earlier expectation that a single node cannot process the full data; the proposal text should be updated accordingly. (2) Spark is 2× slower than Polars at 25 %, so the crossover lies between 25 % and 50 % of the sessions on this machine. (3) Spark's 'memory bytes spilled' counter at 50 % is ~42 GB (uncompressed in-memory estimate) while disk spill is 4.3 GB; the two must not be confused in the text.

Files: `pilots/xo_pandas_{1,5,10}pct.json`, `pilots/xo_spark_{25,50}pct_rep{1,2}.json`, `pilots/xo_spark_100pct_rep1.json`, `pilots/xo_spark_100pct_status.json`, `pilots/xo_fp_*.json`, `pilots/xo_progress.log`, logs `pilots/logs_xo_*.log`; pair tables under `~/data/otto/pilot_out/xo/`.