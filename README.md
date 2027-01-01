# Fast and Fresh Product Recommendations

Session-based product recommendations from 216.7 million shop events: a distributed co-visitation matrix that a stream keeps up to date, with a learned ranker on top.

**Stack:** Apache Spark · Kafka · Structured Streaming · Google Cloud Dataproc · Spark MLlib

## Highlights

- **When a cluster pays off.** At the original data size one 8-core node with default settings is faster than a 4-worker cluster with the same cores and memory (411 s against 464 s). At four times the data the cluster wins: 1762 s against 2127 s for the tuned single node, and the single node with default settings runs out of memory.
- **Fault tolerance.** With one worker VM stopped in the middle of the job, the job still finishes with identical output, 376 s later.
- **Parquet cache.** Writing the matrix to Parquet and reading it back halves the run that builds three matrices: 1454 s against 3025 s without a cache.
- **Streaming.** The stream produces the same pair counts as the batch job, handles 5,361 events/s on four laptop cores (9.8 × the real peak of 549 events/s), and a new event reaches the refreshed top-20 lists in 6.9 s on average (p95 10.7 s, measured at 100× replay speed).
- **Kaggle.** Private leaderboard score from 0.534 (co-visitation only) to 0.584 (rules + MLlib ranker).

## Architecture

```mermaid
flowchart LR
    A[OTTO events<br/>JSONL] --> B[Parquet]
    B --> C[Spark batch job on Dataproc<br/>batch/covis_job.py]
    C --> D[Co-visitation matrices<br/>top-20 neighbours per item]
    B --> E[Kafka producer<br/>event replay]
    E --> F[Kafka topic]
    F --> G[Spark Structured Streaming<br/>streaming/stream_job.py]
    G --> H[Pair-count deltas]
    D --> I[Refreshed matrices]
    H --> I
    I --> J[Candidate rules<br/>recsys/freshness]
    J --> K[MLlib GBT ranker<br/>recsys/ranker]
    K --> L[Top-20 per session]
```

## Results

| Area | Measurement | Result |
|---|---|---|
| Batch | 403.5 M distinct pairs from 216.7 M events, 4 workers | 464 s |
| Batch | 4x data: 2 → 5 workers | 3352 s → 1466 s (92% efficiency) |
| Batch | 4x data: cluster / tuned single node / 64 GB single node | 1762 s / 2127 s / 1734 s |
| Batch | Worker VM stopped during the job | finished, identical output, +376 s |
| Streaming | Pair counts against the batch reference, 1.84 M events | equal for all 11.3 M keys, also after a crash and restart |
| Streaming | Capacity on 2 / 4 / 8 cores | 3,182 / 5,361 / 7,085 events/s |
| Quality | Recall@20: static matrix → hourly refresh → rules → ranker | 0.5167 → 0.5182 → 0.5639 → 0.5745 |
| Kaggle | Private score, v1 → v4 | 0.53417 → 0.58446 |

![One larger machine against a cluster at 4x data](docs/figures/slides_fig_highmem_single.png)

![Recall of the rule order and the ranker](docs/figures/slides_fig_ranker_recall.png)

## Quick start

Download `otto-recommender-system.zip` from the [OTTO Kaggle competition](https://www.kaggle.com/competitions/otto-recommender-system/data) to `~/data/otto/`, then:

```bash
pip install -r requirements.txt
```

```bash
python3 eda/01_convert.py ~/data/otto/otto-recommender-system.zip train.jsonl ~/data/otto/train.parquet
```

```bash
python3 batch/covis_job.py --data ~/data/otto/train.parquet --pct 1 --master 'local[*]' --out /tmp/covis_p1 --label local_p1 --json /tmp/local_p1.json
```

The last command builds the matrix for 1% of the sessions on the local machine and writes timings and a fingerprint of the result to the JSON file.

## Repository structure

| Path | Content |
|---|---|
| `batch/` | Spark co-visitation job, Dataproc scripts, experiment runners, analysis |
| `streaming/` | Kafka producer, Structured Streaming job, tests, benchmarks, demo |
| `recsys/` | Matrix refresh, recommendation rules, MLlib ranker, Kaggle submission |
| `eda/` | Data conversion, dataset statistics, single-machine pilots |
| `results/` | Result file of every run, grouped by component and experiment |
| `docs/` | Technical notes, figures, reports |

## Details

All result tables, the experiment index, Dataproc and streaming run instructions, tool versions and limitations are in [docs/technical-notes.md](docs/technical-notes.md).

## Authors

Muhammed Abdullah Özdemir · Muhammed Furkan Şıhanoğlu · Nurettin Macit

## References

- OTTO dataset: [otto-de/recsys-dataset](https://github.com/otto-de/recsys-dataset) and the [OTTO – Multi-Objective Recommender System](https://www.kaggle.com/competitions/otto-recommender-system) Kaggle competition.
- Chris Deotte, [Candidate ReRank Model](https://www.kaggle.com/code/cdeotte/candidate-rerank-model-lb-0-575), Kaggle notebook: the source of the re-rank rules.
