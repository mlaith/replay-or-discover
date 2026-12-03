#!/usr/bin/env bash
# Spark job in local mode inside WSL.  usage: run_spark.sh <threads> <driver_mem> <args for cloud/spark_job.py...>
source "$(dirname "$0")/env.sh"
T=$1; M=$2; shift 2
mkdir -p ~/spark_tmp
spark-submit --master "local[$T]" --driver-memory "$M" \
  --conf spark.sql.shuffle.partitions=$((T*4)) --conf spark.local.dir=$HOME/spark_tmp \
  --conf spark.sql.session.timeZone=UTC \
  --py-files cloud/listening_spark.py cloud/spark_job.py "$@"
