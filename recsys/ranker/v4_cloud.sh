#!/bin/zsh
# Kaggle v4, cloud part: models on the evaluation split (week-4 labels, k = 100, added features), features and scores of the official test sessions; finished steps are skipped
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
C=otto-rk5; R=$BUCKET/ranker; G=$BUCKET/ranker_feat; cd "$(dirname "$0")"
J() { [ -f ../../results/ranker/ranker_$1.json ] || python3 cloud.py job $C "$@"; }
for T in orders carts clicks; do
  J feat_v4_train_$T train --features $G/eval/features100 --target $T --variant feat --max-rows 10000000 --max-iter 150 --max-depth 6 --k 100 --model $G/models/kaggle_${T}_k100
done
until [ -f ../../results/ranker/ranker_feat_v4_candidates_kaggle.json ]; do sleep 30; done
J feat_v4_features_kaggle features --root $G/kaggle100 --events $R/kaggle/events.parquet --features $G/kaggle100/features100 --k 100 --item-events $BUCKET/data/train.parquet
J feat_v4_score_kaggle score --features $G/kaggle100/features100 --models orders:feat:$G/models/kaggle_orders_k100 carts:feat:$G/models/kaggle_carts_k100 clicks:feat:$G/models/kaggle_clicks_k100 --out $G/kaggle100/pred
python3 cloud.py down $C | tail -1
python3 cloud.py check
