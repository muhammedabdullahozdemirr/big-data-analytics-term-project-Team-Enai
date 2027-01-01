#!/bin/zsh
# feat_rest.sh <k>: training-split features, three models (150 trees, depth 6, feat variant), scoring of the evaluation split, official evaluator
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
K=$1; C=otto-rk5; R=$BUCKET/ranker; G=$BUCKET/ranker_feat; cd "$(dirname "$0")"
B=(--max-rows 10000000 --max-iter 150 --max-depth 6 --k $K)
python3 cloud.py job $C feat_features_train_k$K features --root $G/train --events $R/train/events.parquet --labels $R/train/labels.parquet --features $G/train/features$K --k $K --item-events $G/train/item_events.parquet
for T in orders carts clicks; do
  python3 cloud.py job $C feat_train_${T}_k$K train --features $G/train/features$K --target $T --variant feat $B --model $G/models/${T}_k$K
done
python3 cloud.py job $C feat_score_eval_k$K score --features $G/eval/features$K --models orders:feat:$G/models/orders_k$K carts:feat:$G/models/carts_k$K clicks:feat:$G/models/clicks_k$K --out $G/eval/pred_k$K
python3 eval_preds.py --pred $G/eval/pred_k$K/feat --labels ~/data/otto/local_split/test_labels.jsonl --tmp ~/data/otto/ranker/pred_tmp_feat$K --out ../../results/ranker/ranker_feat_recall.json --key gbt_feat_k$K --baselines best_rule_variant_hourly_d20=0.56392 gbt_norm_big_k50=0.57036
rm -rf ~/data/otto/ranker/pred_tmp_feat$K
