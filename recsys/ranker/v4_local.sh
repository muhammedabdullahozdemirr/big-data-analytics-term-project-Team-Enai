#!/bin/zsh
# Kaggle v4, local part: k = 100 candidates with last-item scores for the official test sessions (4-week matrices)
set -e
BUCKET="${BUCKET:-gs://${PROJECT_ID:?PROJECT_ID is not set (export PROJECT_ID=<your GCP project id>)}-otto}"
S=~/data/otto/ranker; G=$BUCKET/ranker_feat; cd "$(dirname "$0")"
[ -f ../../results/ranker/ranker_feat_v4_candidates_kaggle.json ] && exit 0
zsh $S/guard.sh 3000 8 $S/logs/gen_feat_kaggle100.log python3 -u gen_candidates.py --name feat_kaggle100 --split $S/split_kaggle --train ~/data/otto/train.parquet --base $S/m_kaggle/base_{name}_100pct.parquet --b2b $S/m_kaggle/topk_buy2buy.parquet --out $S/feat_kaggle100 --gcs $G/kaggle100 --stats $S/gen_feat_kaggle100.json --k 100 --extra
cp $S/gen_feat_kaggle100.json ../../results/ranker/ranker_feat_v4_candidates_kaggle.json
