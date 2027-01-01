#!/bin/zsh
# extended candidate tables (k = 100, last-item scores) for the evaluation and training splits; k = 50 is the first 50 of the same table
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
S=~/data/otto/ranker; G=$BUCKET/ranker_feat; cd "$(dirname "$0")"; F="$(dirname "$0")/../freshness"
zsh $S/guard.sh 3000 8 $S/logs/gen_feat_eval.log python3 -u gen_candidates.py --name feat_eval --split ~/data/otto/local_split --train ~/data/otto/local_split/train_sessions.parquet --base ~/data/otto/freshness_out/base_{name}_100pct.parquet --base-stats "$F/base_{name}_100pct.json" --b2b ~/data/otto/freshness_out/topk_buy2buy_local_k50.parquet --labels ~/data/otto/local_split/test_labels.jsonl --out $S/feat_eval --gcs $G/eval --stats $S/gen_feat_eval.json --k 100 --extra
cp $S/gen_feat_eval.json ../../results/ranker/ranker_feat_candidates_eval.json
zsh $S/guard.sh 3000 8 $S/logs/gen_feat_train.log python3 -u gen_candidates.py --name feat_train --split $S/split_train --train $S/split_train/train_sessions.parquet --base $S/m_train/base_{name}_100pct.parquet --b2b $S/m_train/topk_buy2buy.parquet --labels $S/split_train/test_labels.jsonl --out $S/feat_train --gcs $G/train --stats $S/gen_feat_train.json --k 100 --extra
cp $S/gen_feat_train.json ../../results/ranker/ranker_feat_candidates_train.json
