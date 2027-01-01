# Technical notes

Full results, experiment index, run instructions and limitations. The short overview is in the [README](../README.md).

All numbers are read from the files under `results/`. Batch times are compute time (total minus Spark session start) as mean ± sample standard deviation, count matrix, AQE off, shuffle partitions = 64 × data scale, unless a table says otherwise. "4x" is the train set copied four times with shifted session and item ids (867 M events).

## Data

| Step | Size | Source |
|---|---|---|
| Train set, JSON lines | 11.31 GB | `results/batch/local/jsonl_vs_parquet_check.json` |
| Train set, Parquet | 1.61 GB | same |
| Events / sessions | 216,716,096 / 12,899,779 | same |
| Raw ordered pairs | 1,360,138,462 | `results/batch/e1/e1_w2_e2std2_p100_r1.json` |
| Rows sent to the pair shuffle after local pre-aggregation | 599,296,422 (44% of raw pairs) | `results/batch/analysis/shuffle_anatomy.json` |
| Distinct ordered pairs (matrix rows) | 403,500,606 | `results/batch/e1/e1_w2_e2std2_p100_r1.json` |
| Real peak event rate in the data | 549 events/s | `results/streaming/f5_summary.json` |

## Batch results

### Worker scaling

n2-standard-2 workers pinned to Intel Ice Lake (`results/batch/n4/scaling_4x.json`). Efficiency is speed-up over 2 workers divided by the worker ratio.

| Workers | 1x data, s | Efficiency | 4x data, s | Efficiency |
|---|---|---|---|---|
| 2 | 810.5 | 1.00 | 3351.7 | 1.00 |
| 3 | 547.0 | 0.99 | 2283.7 | 0.98 |
| 4 | 464.4 | 0.87 | 1762.4 | 0.95 |
| 5 | 380.4 | 0.85 | 1465.8 | 0.92 |

![Worker scaling at 1x and 4x data](figures/slides_fig_scaling_4x.png)

### One larger machine or a cluster, 4x data

`results/batch/n4/highmem_single.json`

| Configuration | Compute s | Disk spill GB | $ per run |
|---|---|---|---|
| 1 × n2-highmem-8 (8 vCPU, 64 GB) | 1733.8 | 0.0 | 0.295 |
| 4 × n2-standard-2 cluster (8 vCPU, 32 GB) | 1762.4 | 11.26 | 0.288 |
| 1 × n2-standard-8, tuned (8 vCPU, 32 GB) | 2127.0 | 46.63 | 0.280 |
| 1 × n2-standard-8, Dataproc defaults | failed (driver killed by the OOM killer) | – | – |

![One larger machine against a cluster at 4x data](figures/slides_fig_highmem_single.png)

### Fault injection

1x data, 4 workers, one cluster, one night (`results/batch/n4/fault_injection.json`). HDFS reported no missing or corrupt blocks in either run.

| Run | Job finished | Output equal to the base run | Compute s | Tasks in resubmitted stage attempts |
|---|---|---|---|---|
| Undisturbed base | yes | – | 454.1 | 0 |
| Executor processes killed on one worker | yes | yes | 449.0 | 0 (2 tasks failed and were retried) |
| One worker VM stopped | yes | yes | 830.4 | 44 |

### Shuffle partitions and AQE

Full data, 4 × e2-standard-2, three runs each (`results/batch/e3_e5/e3_*`, `results/batch/e1/e1_w4_e2std2_p100_r*`). CPU platform not pinned.

| Setting | Compute s | Disk spill GB | Executors lost per run |
|---|---|---|---|
| 16 partitions, AQE off | 1174 ± 95 | 18.12 | 1 / 0 / 5 |
| 64 partitions, AQE off | 772 ± 5 | 0.43 | 0 / 0 / 0 |
| 200 partitions, AQE off | 812 ± 24 | 0.00 | 0 / 0 / 0 |
| 512 partitions, AQE off | 901 ± 24 | 2.39 | 0 / 0 / 0 |
| 200 initial partitions, AQE on | 783 ± 23 | 0.00 | 0 / 0 / 0 |

### Caching

Full data, three matrices plus top-20, 64 partitions, three runs each (`results/batch/e3_e5/e5_*`, `e5b_*`). CPU platform not pinned.

| Cluster | Cache | Compute s | Shuffle write GB | Executors lost per run |
|---|---|---|---|---|
| 4 × e2-standard-2 | none | 3025 ± 177 | 72.18 | 1 / 3 / 1 |
| 4 × e2-standard-2 | memory (`MEMORY_AND_DISK`) | 1728 ± 102 | 26.09 | 4 / 7 / 5 |
| 4 × e2-standard-2 | Parquet on HDFS | 1454 ± 57 | 26.09 | 1 / 0 / 0 |
| 4 × e2-highmem-2 | memory | 1616 ± 15 | 26.44 | 0 / 0 / 0 |
| 4 × e2-highmem-2 | Parquet on HDFS | 1542 ± 41 | 26.44 | 0 / 0 / 0 |

## Streaming results

One laptop (Apple M2 Pro), Kafka in Docker, Spark `local[N]`, 24 hours of test events (1,840,512 events).

| Measurement | Value | Source |
|---|---|---|
| Streaming pair counts against the batch reference (28,338,032 pairs) | equal for all 11,347,316 keys | `results/streaming/d1_equality.json` |
| Same check after killing and restarting the stream | equal | `results/streaming/crash_d1_s20_equality.json` |
| Real peak event rate in the data | 549 events/s | `results/streaming/f5_summary.json` |
| Capacity, `local[4]`, median of 3 runs | 5,413.9 events/s (9.86 × the real peak) | `results/streaming/f5_s100_cap_r*.json` |
| Capacity with 2 / 4 / 8 cores, mean of 3 runs | 3,182 / 5,361 / 7,085 events/s | `results/streaming/f7_cores_summary.json` |
| Latency, producer send → pair-count delta written | mean 4.82 s, p95 7.37 s | `results/streaming/e2e_lag.json` |
| Latency, producer send → refreshed top-20 written | mean 6.94 s, p95 10.69 s | same |

The latency run replays the events at 100× speed with a 5-second trigger on 4 cores; the seconds are wall-clock seconds at that speed, measured for every event.

### Watermark loss on an 8-partition topic

In backlog mode on an 8-partition topic (`maxOffsetsPerTrigger` 10000, watermark delay 10 minutes) the stream dropped 9,093 of 1,840,512 rows as late, in 26 of 185 micro-batches, and the pair counts no longer matched the reference. The cause was found (`results/streaming/f8_watermark_cause.json`):

- The rate limiter gives each partition a share of the batch proportional to its remaining backlog, not to event time, so the partitions drift apart in event time. Within one micro-batch the partitions were up to 2,650 s apart.
- The watermark is global: the largest event time read so far over all partitions minus the delay. A record is dropped when its event time is at or below the watermark reported for the previous batch.
- Records of the slowest partitions lagged the front by up to 796 s, more than the 600 s delay. All drops came from two partitions (8,969 and 124 rows).
- An offline model of these two rules reproduces every batch offset, every reported watermark and the dropped count of 9,093 exactly. On the 4-partition topic the largest lag is 46 s and no row is dropped, as measured.

Candidate fixes were measured on the same topic (`results/streaming/f8_watermark_candidates.json`):

| Setting | Rows dropped | Equal to reference | Capacity events/s |
|---|---|---|---|
| 10000 per trigger, 10 min delay (baseline) | 9,093 | no | 7,091.5 |
| 5000 per trigger, 10 min delay | 79,068 | no | 4,723.0 |
| 10000 per trigger, 13 min delay | 127 | no | 6,873.6 |
| 10000 per trigger, 14 min delay | 0 | yes | 6,761.4 |
| 10000 per trigger, 15 min delay | 0 | yes | 6,924.7 |

## Recommendation quality

Recall@20 with the official OTTO evaluator on a local split (three train weeks, 1,783,737 test sessions).

| System | Recall@20 | Source |
|---|---|---|
| Count matrix, never refreshed | 0.51667 | `results/freshness/full_static_100pct.json` |
| Count matrix, refreshed daily | 0.51776 | `results/freshness/full_daily_100pct.json` |
| Count matrix, refreshed hourly | 0.51822 | `results/freshness/full_hourly_100pct.json` |
| Type-specific matrices, refreshed hourly | 0.52165 | `results/freshness/final_system.json` |
| + candidate re-rank rules | 0.56392 | `results/freshness/recs_v2.json` |
| + Spark MLlib GBT ranker, 50 candidates | 0.57036 | `results/ranker/ranker_summary.json` |
| + added features, 100 candidates | 0.57453 | `results/ranker/ranker_feat_summary.json` |

![Recall by test day for static, daily and hourly matrices](figures/slides_fig_freshness.png)

![Recall of the rule order and the ranker](figures/slides_fig_ranker_recall.png)

Kaggle, late submissions to the closed competition (`results/kaggle_scores.json`):

| Submission | Public | Private |
|---|---|---|
| v1: co-visitation, hourly refresh | 0.53531 | 0.53417 |
| v2: + re-rank rules | 0.57342 | 0.57325 |
| v3: + GBT ranker | 0.57889 | 0.57913 |
| v4: + added features, 100 candidates | 0.58464 | 0.58446 |

Total cloud spend for all experiments: 31.09 $ at list prices (`results/cluster_ledger.json`).

## Experiment index

| Code | Question | Main result | Files |
|---|---|---|---|
| e1 | Scaling with 2 to 5 e2-standard-2 workers (CPU platform not pinned) | Full data: 1430 ± 20 s with 2 workers, 772 ± 5 s with 4, 675 ± 43 s with 5 | `results/batch/e1/` |
| e2, e2b | Other machine types and a single node (CPU platform not pinned) | 4 × n2-standard-2 689 ± 3 s, 2 × e2-standard-4 701 ± 15 s, 4 × e2-highmem-2 773 ± 41 s, 1 × e2-standard-8 406 ± 1 s | `results/batch/e2/` |
| e3 | Shuffle partition count and AQE | 64 partitions fastest (772 ± 5 s); 16 partitions 1174 ± 95 s with lost executors | `results/batch/e3_e5/e3_*` |
| e5, e5b | Caching: none, memory, Parquet | Parquet 1454 ± 57 s against 3025 ± 177 s without a cache | `results/batch/e3_e5/e5*_*` |
| e6 | Data scaling 1x, 2x, 4x on Ice Lake | 4 workers: 464.4 / 837.0 / 1762.4 s | `results/batch/e6/` |
| i2 | Packed 64-bit pair key against two columns | 4x data: shuffle 58.8 → 50.6 GB, 1741.0 → 1664.5 s; no gain at 1x (449.0 against 468.4 s) | `results/batch/i2/` |
| n4 | Worker scaling at 4x, large single machine, fault injection, projection | tables above | `results/batch/n4/` |
| recall | Recall of the matrices built on the cluster | Count matrix: Recall@20 0.51753 | `results/batch/recall/` |
| local | Laptop reference run, on AC power | 259.2 ± 10.6 s | `results/batch/local/` |
| analysis | Shuffle by stage, combiner ratio, Cloud Logging evidence | 44% of raw pairs leave a partition after local pre-aggregation | `results/batch/analysis/` |
| streaming | Equality, crash recovery, capacity, latency, cores, watermark | tables above | `results/streaming/` |
| freshness | Recall gain from refreshing the matrices | tables above | `results/freshness/` |
| ranker | Two-stage recommendation with an MLlib ranker | tables above | `results/ranker/` |
| eda | Dataset statistics and single-machine pilots | 20% sample: count matrix Recall@20 0.5038, popularity only 0.00575 | `results/eda/` |

## Setup

| Tool | Version used |
|---|---|
| Python | 3.12.9 |
| Apache Spark (PySpark) | 4.2.0 locally; Dataproc image `3.0-debian13` in the cloud |
| Java | OpenJDK 17 |
| Kafka | `apache/kafka:3.9.1` Docker image |
| Docker | 28.5.1 |
| Google Cloud CLI | `gcloud` with Dataproc, Compute Engine and Cloud Storage access |

```bash
pip install -r requirements.txt
```

The shell scripts call the interpreter in the `PY` variable. It defaults to `$HOME/miniconda3/bin/python3`; set `PY` to use another one, for example `export PY=$(which python3)`.

## Data preparation

All scripts expect the data under `~/data/otto`.

1. Download `otto-recommender-system.zip` from the [OTTO Kaggle competition](https://www.kaggle.com/competitions/otto-recommender-system/data) to `~/data/otto/`.
2. Convert JSONL to Parquet (columns `session`, `aid`, `ts` in seconds, `type`, `idx`):

   ```bash
   python3 eda/01_convert.py ~/data/otto/otto-recommender-system.zip train.jsonl ~/data/otto/train.parquet
   ```

   ```bash
   python3 eda/01_convert.py ~/data/otto/otto-recommender-system.zip test.jsonl ~/data/otto/test.parquet
   ```

3. For Recall@20, clone [otto-de/recsys-dataset](https://github.com/otto-de/recsys-dataset) to `~/data/otto/recsys-dataset` and build the local split with its `testset.py` (seed 42) into `~/data/otto/local_split`.

## Running

### Local sample

One percent of the sessions, local master:

```bash
python3 batch/covis_job.py --data ~/data/otto/train.parquet --pct 1 --master 'local[*]' --out /tmp/covis_p1 --label local_p1 --json /tmp/local_p1.json
```

The run JSON holds the timings and an order-independent fingerprint of the matrix. `batch/reference_polars.py` computes the same matrix with Polars and `batch/compare_fp.py` compares the two fingerprints.

### Full run on Dataproc

Set your own project and bucket first; the scripts stop with an error message when `PROJECT_ID` is not set. `BUCKET` defaults to `gs://$PROJECT_ID-otto`.

```bash
export PROJECT_ID=<your GCP project id>
```

```bash
export BUCKET=gs://<your bucket>
```

Every script prints its `gcloud` command and runs it only with `CONFIRM=yes`. Clusters are created with idle and age auto-delete limits.

```bash
CONFIRM=yes batch/dataproc/setup_bucket.sh all
```

```bash
CONFIRM=yes batch/dataproc/create_cluster.sh otto-w4 w4 n2-standard-2
```

```bash
CONFIRM=yes batch/dataproc/submit_job.sh otto-w4 my_run_r1 --pct 100 --shuffle-partitions 64
```

```bash
batch/dataproc/fetch_eventlog.sh my_run_r1
```

```bash
CONFIRM=yes batch/dataproc/delete_cluster.sh otto-w4
```

```bash
batch/dataproc/check_clusters.sh
```

### Streaming demo

Start Kafka, then run the demo. It replays events into Kafka, runs the streaming job and prints how the recommendations of a few sessions change.

```bash
docker compose -f streaming/kafka/docker-compose.yml up -d
```

```bash
python3 streaming/demo.py --hours 1 --mod 20 --speed 100
```

The demo prints its messages in Turkish. It needs the local split and a base matrix from `recsys/freshness/build_base.py`.

### Evaluation

`recsys/freshness/run_variant.py` and `run_recs_v2.py` compute Recall@20 on the local split with the official evaluator. `recsys/ranker/chain.sh` trains the ranker on Dataproc, scores the evaluation split and evaluates it. The scripts in `batch/analysis/` rebuild the summary files from the run JSONs.

## Limitations

- When the data fits in memory, one machine is as fast as the cluster. At 1x data the laptop reference (259.2 s) is faster than every cloud configuration measured, on different hardware.
- The 2x and 4x data sets are copies of the same four weeks with shifted ids, not new traffic.
- The 4-worker point at 1x is a single run. The 2-worker cluster at 4x used 110 GB worker disks instead of 55 GB, which may favour that point.
- Experiments e1, e2, e3 and e5 ran without a pinned CPU platform; their absolute times are not comparable with the Ice Lake runs.
- The 13x projection in `results/batch/n4/projection.json` is a fit through three points, not a measurement.
- Streaming was measured on one laptop that also ran Kafka and the producer. Latency was measured at 100× replay speed, not at the real event rate.
- With a 10-minute watermark the stream loses rows when it drains a backlog from an 8-partition topic; a 14-minute delay removed the loss in the measured case.
- Refreshing the matrices hourly instead of never adds 0.00155 Recall@20 for the count matrix on this data; the gain is small.
- In the local evaluation the hourly refresh sees complete test sessions, while the Kaggle test set has only truncated sessions.
- The three- and five-worker training runs of the ranker do not show a clear speed-up.
- Costs are list prices multiplied by cluster lifetime, not billing records.
- Paths inside result files refer to the repository layout at run time.

## Reports

- [Project proposal](reports/proposal.pdf)
- [Progress report](reports/progress_report.pdf)
