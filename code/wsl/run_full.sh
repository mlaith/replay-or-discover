#!/usr/bin/env bash
# Full-data analytics: Spark (16 threads) then DuckDB (16 threads, 10 GB), all users. Logs in results/full/.
cd "$(dirname "$0")/../.."
mkdir -p results/full
/usr/bin/time -v bash code/wsl/run_spark.sh 16 10g --input data/events --users task1/users.parquet \
  --out results/full --tag spark_full --mode analytics --cluster laptop16 > results/full/spark_full.log 2>&1
echo "spark exit $?" >> results/full/status.txt
/usr/bin/time -v bash code/wsl/run_duckdb.sh --parquet "../data/events/*.parquet" --users ../task1/users.parquet \
  --out ../results/full --tag duck_full --threads 16 --mem 10GB --analytics --cluster laptop16 > results/full/duck_full.log 2>&1
echo "duck exit $?" >> results/full/status.txt
