#!/bin/zsh
# round 1 of the new-feature experiment (k = 50); also prepares the k = 100 evaluation features while the training candidates are still generated locally
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
C=otto-rk5; R=$BUCKET/ranker; G=$BUCKET/ranker_feat; cd "$(dirname "$0")"
until [ -f ../../results/ranker/ranker_feat_candidates_eval.json ]; do sleep 30; done
sleep 1500
MAX_AGE=6h python3 cloud.py up $C 5 6 | tail -1
for K in 50 100; do
  python3 cloud.py job $C feat_features_eval_k$K features --root $G/eval --events $R/eval/events.parquet --labels $R/eval/labels.parquet --features $G/eval/features$K --k $K --item-events $BUCKET/data/local_split/train_sessions.parquet
done
until [ -f ../../results/ranker/ranker_feat_candidates_train.json ]; do sleep 30; done
zsh feat_rest.sh 50
