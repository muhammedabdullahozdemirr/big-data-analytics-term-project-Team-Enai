#!/bin/zsh
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
HERE="$(cd "$(dirname "$0")" && pwd)"; EDA="$(dirname "$HERE")/results/eda"; P="$EDA/pilots"; D=$HOME/data/otto/pilot_out
cd $HOME/data/otto
for rep in 1 2; do
  for m in 1 2 4 8; do
    $HOME/miniconda3/bin/python3 "$HERE/spark_covis.py" --pq $HOME/data/otto/train.parquet --pct 10 --master "local[$m]" --json "$P/b2_local${m}_rep${rep}.json" --eventdir $D/spark-events > "$P/logs_b2_local${m}_rep${rep}.log" 2>&1
    echo "done local[$m] rep$rep $(date +%H:%M:%S)"
  done
  $HOME/miniconda3/bin/python3 "$HERE/spark_covis.py" --pq $HOME/data/otto/train.parquet --pct 10 --master "local[8]" --salt 16 --json "$P/b3_local8_salt16_rep${rep}.json" --eventdir $D/spark-events > "$P/logs_b3_salt16_rep${rep}.log" 2>&1
  echo "done salt16 rep$rep $(date +%H:%M:%S)"
done
echo ALL_DONE
