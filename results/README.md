# Results

One JSON file per run, plus the summary files built from them.

| Folder | Content |
|---|---|
| `batch/e1`, `e2`, `e3_e5`, `e6`, `i2`, `n4` | Dataproc runs of the co-visitation job, one folder per experiment |
| `batch/recall` | Recall@20 of the matrices built on the cluster |
| `batch/local` | Laptop reference runs |
| `batch/analysis` | Summaries derived from several experiments and saved Cloud Logging records |
| `streaming` | Kafka + Structured Streaming runs |
| `freshness` | Recall runs with static, daily and hourly matrices; `exploratory/` holds early runs on 20% of the data |
| `ranker` | Splits, candidate tables, training runs and recall of the MLlib ranker |
| `eda` | Dataset statistics, pilots and checks made for the proposal |
| `cluster_ledger.json` | Every cluster that was created, with lifetime and hourly price |
| `kaggle_scores.json` | Kaggle submissions and scores |

Paths inside result files refer to the repository layout at run time. File names did not change when the folders were reorganised, so a file named in a `source` field can be found by its name.

`batch/paths.py` maps a result file name to its folder; the analysis scripts use it to read and write these files.
