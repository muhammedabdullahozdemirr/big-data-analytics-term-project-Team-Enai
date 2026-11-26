# OTTO Dataset — Exploratory Data Analysis for the Proposal

Dataset: Kaggle `otto-recommender-system` (OTTO GmbH, 2022). Machine: Apple M2 Pro, 16 GB RAM, Polars 2.0 (streaming engine). All numbers below are measured on the full data unless marked *extrapolated*. Raw data lives in `~/data/otto`; scripts in `eda/scripts/`, raw outputs in `eda/*.json`, figures in `eda/figures/`.

Timestamps in the source are Unix milliseconds; they were stored as seconds (`ts // 1000`) to fit `int32`. Daily/hourly aggregation uses CEST (UTC+2), the store's local time; the data starts exactly at local midnight.

## 1. Raw data and conversion (JSONL → Parquet)

| File | JSONL (uncompressed) | Parquet (zstd) | Ratio | Rows (events) | Sessions | Conversion time | Peak RSS |
|---|---|---|---|---|---|---|---|
| train | 11.31 GB | 1.56 GB (1.61 GB with the `idx` column added later) | 7.3× | 216,716,096 | 12,899,779 | 130 s | 1.87 GB |
| test | 0.40 GB | 0.05 GB | 7.6× | 6,928,123 | 1,671,803 | 5 s | – |
| zip (both + sample_submission) | 11.89 GB | 2.08 GB | | | | | |

Schema: `session int32, aid int32, ts int32 (s), type int8 (0=clicks, 1=carts, 2=orders), idx int16 (original event position in the session, added for deterministic tie-breaking)`, one row per event. Conversion streamed `unzip -p` through 150k-session chunks, so the JSONL never touched disk.

## 1b. Local train/test split (Kaggle test labels are hidden)

Created with the official `otto-de/recsys-dataset` `src/testset.py` (`--days 7 --seed 42`) from `train.jsonl`: sessions starting in the last 7 days become the test set, earlier sessions are trimmed at the split point, test events with items unseen in train are dropped, and each test session is cut at a random point with the remainder kept as labels. Output in `~/data/otto/local_split/`; the run took 34 min and peaked at 8.6 GiB (9.2 GB) RSS (pandas, single-threaded).

| File | JSONL | Parquet | Sessions | Events | Items | Period (CEST) | clicks / carts / orders |
|---|---|---|---|---|---|---|---|
| train_sessions | 9.55 GB | 1.16 GB (1.20 GB with `idx`) | 10,584,517 | 163,441,169 | 1,825,325 | 08-01 → 08-21 (21 d) | 146.9 M / 12.7 M / 3.9 M |
| test_sessions_full | 0.91 GB | 0.10 GB | 1,783,737 | 15,160,611 | 1,116,346 | 08-22 → 08-28 (7 d) | 13.5 M / 1.3 M / 0.4 M |
| test_sessions (truncated inputs) | 0.49 GB | 0.06 GB | 1,783,737 | 7,580,968 | 856,089 | 08-22 → 08-28 | 6.9 M / 0.6 M / 0.07 M |
| test_labels | 0.10 GB | – | 1,783,737 | – | – | – | 1.74 M sessions with click label, 301 K with cart labels (570 K aids), 150 K with order labels (312 K aids) |

The local test week (15.2 M full events, 1.78 M sessions) is 2.2× the size of the Kaggle test week (6.9 M truncated events) and is the natural Kafka replay source: it has ground truth, so Recall@20 can be computed for both the batch matrix and the incrementally updated one.

## 2. Basic statistics (train)

| Metric | Value |
|---|---|
| Events | 216,716,096 |
| Sessions | 12,899,779 |
| Distinct items (aid) | 1,855,603 |
| Time span | 2022-08-01 00:00 → 2022-08-28 23:59 CEST (28 days) |
| clicks | 194,720,954 (89.85 %) |
| carts | 16,896,191 (7.80 %) |
| orders | 5,098,951 (2.35 %) |

Test (one further week, 2022-08-29 → 09-04): 6.93 M events, 1.67 M sessions, 783 K items, clicks/carts/orders = 90.8 / 8.2 / 0.9 % (test sessions are truncated, so they are much shorter: mean 4.1, median 2).

## 3. Session length (events per session, train)

| mean | median | p90 | p99 | max | sessions > 30 events | events beyond the 30-event cap |
|---|---|---|---|---|---|---|
| 16.8 | 6 | 39 | 176 | 500 | 13.0 % | 37.8 % |

Heavy-tailed: half of the sessions have ≤ 6 events, but 13 % of sessions exceed 30 events and together own 38 % of all events. Keeping only the last 30 events per session (the standard OTTO co-visitation rule) removes 37.8 % of events and bounds per-session pair generation at 30×29 = 870 ordered pairs. Figure: `figures/session_length_train.png` (log-log histogram).

## 4. Item popularity (events per item, train)

| mean | median | p90 | p99 | max | top 1 % items | top 5 % | top 10 % | top 100 items | items ≤ 5 events |
|---|---|---|---|---|---|---|---|---|---|
| 116.8 | 20 | 183 | 1,678 | 129,004 | 38.2 % of events | 64.25 % | 75.7 % | 2.5 % | 5.7 % |

Strong heavy-tailed (long-tail) skew (Figure `figures/item_popularity_loglog_train.png`). For a distributed `groupBy(aid_a, aid_b)` this means hot keys: the 18.5 K most popular items generate roughly 38 % of all pairs on the `aid_a` side, so naive hash partitioning by `aid_a` produces straggler partitions; salting or partitioning on the (aid_a, aid_b) pair is required.

## 5. Time profile (train, CEST)

| Metric | Value |
|---|---|
| Daily events: mean / min / max | 7.74 M / 6.53 M / 10.53 M (peak Sunday 2022-08-14) |
| Hourly events: mean / max | 322 K / 739 K |
| Mean events/s over the 28 days | 89.6 |
| Busiest hour, average events/s | 205 |
| Busiest minute, average events/s | 224 |
| p99 / max events in a single second | 201 / 549 |

Clear daily cycle: night floor ≈ 10 events/s, evening peak ≈ 164 events/s averaged over the 28 days (the single busiest hour reaches 205 events/s) (Figure `figures/time_profile_train.png`). For Kafka replay: a 1× real-time replay is ~90 events/s on average with 550 events/s bursts. Replay budgets at accelerated speed (28-day log = 2,419,200 s; one week = 604,800 s):

| Speed-up | Avg rate | Peak-second rate | 28-day train log | One week |
|---|---|---|---|---|
| 1× | 90 /s | 549 /s | 28 d | 7 d |
| 100× | 9.0 K /s | 54.9 K /s | 6.7 h | 1.7 h |
| 1000× | 89.6 K /s | 549 K /s | 40 min | 10 min |

100× is a comfortable single-broker load and keeps the time-based semantics (24 h windows become 14.4 min); 1000× stresses the consumer side and is useful for a throughput ceiling experiment on the last week only.

## 6. Co-visitation pair explosion (the key number)

Rule: per session keep the last 30 events (by timestamp); emit every ordered pair (aid_a, aid_b), aid_a ≠ aid_b, with |ts_a − ts_b| ≤ 24 h. Measured on session samples (`session % 100 < p`), script `03_covis.py`:

| Sample | Sessions | Events | Events after cap | Raw pairs | Distinct pairs | Pairs/session | Wall time | Peak RSS |
|---|---|---|---|---|---|---|---|---|
| 1 % | 128,998 | 2.17 M | 1.35 M | 13.6 M | 6.1 M | 105.3 | 1.3 s | 1.3 GiB |
| 5 % | 644,990 | 10.8 M | 6.7 M | 68.2 M | 28.0 M | 105.7 | 3.3 s | 2.9 GiB |
| 10 % | 1,289,980 | 21.7 M | 13.5 M | 136.4 M | 53.0 M | 105.8 | 6.6 s | 3.3 GiB |
| 25 % | 3,224,950 | 54.2 M | 33.7 M | 340.5 M | 120.7 M | 105.6 | 18.5 s | 8.1 GiB |
| 50 % | 6,449,900 | 108.4 M | 67.4 M | 680.7 M | 222.0 M | 105.5 | 247.1 s* | 7.5 GiB* |
| **100 % (extrapolated)** | 12,899,779 | 216.7 M | ~134.9 M | **≈ 1.36 B** | **≈ 0.41–0.43 B** | 105.6 | see §7 | > 16 GiB |

\* 50 % = mean of two repeated runs with other applications closed (247.2 s / 247.1 s, peak RSS 6.8 / 8.3 GiB); a first run with other apps open took 344.8 s. At 50 % the group-by phase goes from 13 s (25 %) to 237 s: Polars' streaming engine starts spilling under memory pressure, so the reported RSS understates the working set. Raw/distinct counts differ by < 400 pairs between runs because ties in `ts` make the last-30 selection order non-deterministic.

Extrapolation: raw pairs grow exactly linearly (105.6 pairs/session, constant across samples) → **1.36 billion raw ordered pairs**. Distinct (aid_a, aid_b) keys grow sub-linearly with exponent 0.92 (log-log linear fit over all samples; 0.88 on the last two points) → **≈ 410–430 million distinct pairs**.

Intermediate data volume. These are **upper bounds**: they count every raw pair as if it were shuffled individually, i.e. before Spark's map-side combine (partial aggregation within each input partition). With map-side combine the shuffled volume lies between the distinct-pair size and the raw-pair size, depending on how many duplicate keys co-occur inside a partition:

| Representation | Size |
|---|---|
| raw pairs, 2 × int32 (8 B/pair) | 10.9 GB |
| raw pairs, 2 × int32 + float32 weight (12 B/pair) | 16.3 GB |
| raw pairs as Spark unsafe rows / JVM objects (~24 B/pair) | ~33 GB |
| distinct pairs with count, 12 B/pair | 5.2 GB |

So one full co-visitation pass expands 1.56 GB of Parquet into up to 11–33 GB of intermediate pairs (7–21× the input, before map-side combine), which does not fit in 16 GB of RAM on one node. Figure: `figures/covis_scaling.png`.

## 7. Single-node baseline (Polars, M2 Pro 16 GB)

| Sample | Wall time | Peak RSS (GiB, ru_maxrss) | Throughput |
|---|---|---|---|
| 1 % | 1.3 s | 1.3 | 10.5 M pairs/s |
| 5 % | 3.3 s | 2.9 | 20.7 M pairs/s |
| 10 % | 6.6 s | 3.3 | 20.7 M pairs/s |
| 25 % | 18.5 s | 8.1 | 18.4 M pairs/s |
| 50 % | 247.1 s (2 runs: 247.2 / 247.1) | 7.5 (spilling) | 2.8 M pairs/s |

Extrapolation to 100 %:
- If scaling stayed linear (fit on 1–25 %): ≈ 73 s. This is the ideal that a cluster with enough aggregate memory should approach.
- Beyond 25 % the single node shows **super-linear degradation**: 2× the data (25 % → 50 %) cost 13.4× the wall time, because the working set no longer fits in memory and the engine spills. The raw pair table for 100 % (11–33 GB upper bound) exceeds RAM, so further degradation is expected; no wall-time figure is given for 100 %.

A full-data single-node run was therefore not attempted; it is the baseline the Spark cluster run in the project will be compared against.

## 8. Implications for the proposal

- The batch job is a classic shuffle-heavy self-join: 217 M events → 1.36 B pairs → 0.42 B keys. It is shuffle- and memory-bound, not CPU-bound, which is exactly what Spark's partitioned groupBy/reduceByKey addresses.
- Item skew (top 1 % of items = 38 % of events) motivates salted keys / pair-level partitioning and a per-item top-k (e.g. 20) truncation of the final matrix.
- Streaming: the real event rate is 90 events/s average, 550 events/s peak. A Kafka producer replaying the test week (6.9 M events) at 10–100× speed gives a realistic Structured Streaming workload; 24-hour windows and the 30-event cap map onto stateful aggregation with watermarks.

## Key numbers (for the proposal)

1. **Scale:** 216.7 M events, 12.9 M sessions, 1.86 M items over 28 days (train) + 6.9 M events / 1.67 M sessions in the Kaggle test week; 11.3 GB JSONL → 1.56 GB Parquet (7.3× compression, 130 s streaming conversion). Local time-based split (official OTTO script): 21-day train with 163.4 M events / 10.6 M sessions, 7-day labelled test with 15.2 M events / 1.78 M sessions.
2. **Pair explosion:** the co-visitation rule (last 30 events, 24 h window) yields ≈ 1.36 billion raw (aid_a, aid_b) pairs (105.6 per session) and ≈ 0.42 billion distinct pairs, i.e. up to 11–33 GB of intermediate pairs (upper bound before map-side combine) from a 1.56 GB input.
3. **Single-node limit:** Polars on an M2 Pro / 16 GB handles 25 % of the data in 18.5 s (8.1 GiB peak) but degrades to 247 s at 50 % due to memory spill (13.4× slower for 2× data, super-linear degradation); 100 % exceeds RAM, versus ~73 s under ideal linear scaling.
4. **Skew:** the top 1 % of items receive 38.2 % of all events (top 10 % → 75.7 %), producing hot keys that require salting/pair-level partitioning in the distributed groupBy.
5. **Session heavy tail:** median 6 events but p99 = 176 and max = 500; 13 % of sessions exceed 30 events and hold 38 % of events, so the 30-event cap is what keeps pair generation bounded (≤ 870 pairs/session).
6. **Streaming rate:** 89.6 events/s on average, 205 events/s in the busiest hour, 549 events/s peak second. A 100× Kafka replay (~9 K events/s avg, ~55 K/s peak) takes 6.7 h for the 28-day log or 1.7 h for one week; 1000× takes 40 min / 10 min.

## Files

- `scripts/01_convert.py` – streamed JSONL→Parquet converter; `02_stats.py` – §2–5 statistics and figures; `03_covis.py` – pair counting on a session sample; `04_extrapolate.py` – §6–7 extrapolation and scaling figure.
- `stats_train.json`, `stats_test.json`, `local_split_stats.json`, `covis_train_{1,5,10,25,50}.json` (50 % = mean of `covis_train_50_rerun{1,2}.json`; `covis_train_50_initial_apps_open.json` is the first noisy run), `covis_test_100.json`, `covis_extrapolation.json` – raw outputs.
- `figures/session_length_train.png`, `figures/item_popularity_loglog_train.png`, `figures/time_profile_train.png`, `figures/covis_scaling.png` (+ `_test` variants).
