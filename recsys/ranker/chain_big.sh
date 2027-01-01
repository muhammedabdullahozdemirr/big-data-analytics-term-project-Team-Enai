#!/bin/zsh
# larger setting on the normalised features, then a repeat of the 5-worker timing run
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
G=$BUCKET/ranker; cd "$(dirname "$0")"; B=(--max-rows 10000000 --max-iter 150 --max-depth 6)
for T in orders carts clicks; do
  python3 cloud.py job otto-rk5 train_${T}_norm_big train --features $G/train/features --target $T --variant norm $B --model $G/models/${T}_norm_big
done
python3 cloud.py job otto-rk5 score_eval_norm_big score --features $G/eval/features --models orders:norm:$G/models/orders_norm_big carts:norm:$G/models/carts_norm_big clicks:norm:$G/models/clicks_norm_big --out $G/eval/pred_big
python3 cloud.py job otto-rk5 time_orders_norm_w5_r2 train --features $G/train/features --target orders --variant norm --model $G/models/time_orders_w5_r2
python3 eval_preds.py --pred $G/eval/pred_big/norm --labels ~/data/otto/local_split/test_labels.jsonl --tmp ~/data/otto/ranker/pred_tmp_big --out ../../results/ranker/ranker_recall.json --key gbt_norm_big --baselines same_pool_rule_order_hourly_d50=0.56229 best_rule_variant_hourly_d20=0.56392 gbt_norm=0.56911
