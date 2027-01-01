#!/bin/zsh
# models for Kaggle: same larger setting, trained on the evaluation split (week-4 labels, 3-week matrices); then the 5-worker timing repeat
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
G=$BUCKET/ranker; cd "$(dirname "$0")"; B=(--max-rows 10000000 --max-iter 150 --max-depth 6)
for T in orders carts clicks; do
  python3 cloud.py job otto-rk5 kaggle_train_${T} train --features $G/eval/features --target $T --variant norm $B --model $G/models/kaggle_${T}
done
python3 cloud.py job otto-rk5 time_orders_norm_w5_r2 train --features $G/train/features --target orders --variant norm --model $G/models/time_orders_w5_r2
