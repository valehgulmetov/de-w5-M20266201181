#!/usr/bin/env bash
# WSL-də bütün addımları işlədir, çıxışı results/ qovluğuna yazır.
# İstifadə: W5_DATA=~/w5data bash run_all.sh
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONIOENCODING=utf-8 PYTHONWARNINGS=ignore
mkdir -p results
for s in s1_prep s2_clean s3_join_agg s4_skew s5_perf s6_lake; do
  echo ">>> $s"
  if [ "$s" = s4_skew ]; then export HOLD_UI=${HOLD_UI_S4:-0}; else export HOLD_UI=0; fi
  python src/$s.py 2>&1 | grep -v -E "WARN NativeCodeLoader|Setting default log level|To adjust logging level|WARN Utils: Your hostname|WARN Utils: Set SPARK_LOCAL_IP" | tee results/$s.txt
done
