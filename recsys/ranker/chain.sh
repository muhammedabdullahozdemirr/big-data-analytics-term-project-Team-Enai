#!/bin/zsh
# chain.sh <variant>: train the three targets on the training split, score the evaluation split, run the official evaluator
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
V=$1; G=$BUCKET/ranker; cd "$(dirname "$0")"
for T in orders carts clicks; do
  python3 cloud.py job otto-rk5 train_${T}_${V} train --features $G/train/features --target $T --variant $V --model $G/models/${T}_${V}
done
python3 cloud.py job otto-rk5 score_eval_${V} score --features $G/eval/features --models orders:$V:$G/models/orders_$V carts:$V:$G/models/carts_$V clicks:$V:$G/models/clicks_$V --out $G/eval/pred
python3 eval_preds.py --pred $G/eval/pred/$V --labels ~/data/otto/local_split/test_labels.jsonl --tmp ~/data/otto/ranker/pred_tmp --out ../../results/ranker/ranker_recall.json --key gbt_$V --baselines same_pool_rule_order_hourly_d50=0.56229 best_rule_variant_hourly_d20=0.56392
