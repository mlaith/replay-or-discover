#!/usr/bin/env bash
# Laptop scaling grid (WSL2): Spark local[T], T in 1 2 4 8 16, users 25/50/100%, 3 repeats, core metrics.
# Then the whole-file ingestion test. Resumable: a run whose JSON already exists is skipped.
# usage (from project root, inside WSL):  nohup bash code/wsl/run_bench_grid.sh > results/bench_laptop/grid.log 2>&1 &
cd "$(dirname "$0")/../.."
OUT=results/bench_laptop; mkdir -p $OUT/runs $OUT/time
THREADS="1 2 4 8 16"; MEM=10g
# WSL's virtual disk (ext4.vhdx) lives on C:. Space it already holds but ext4 doesn't use is reusable;
# beyond that it must grow on C:. Real free = min(ext4 avail, C: free + (vhdx size - ext4 used)).
VHDX=/mnt/c/Users/henry/AppData/Local/Packages/CanonicalGroupLimited.Ubuntu22.04LTS_79rhkp1fndgsc/LocalState/ext4.vhdx
free_gb() { local a u c v r
  a=$(df -BG --output=avail "$HOME" | tail -1 | tr -dc 0-9); u=$(df -BG --output=used "$HOME" | tail -1 | tr -dc 0-9)
  c=$(df -BG --output=avail /mnt/c | tail -1 | tr -dc 0-9); v=$(( $(stat -c %s "$VHDX" 2>/dev/null || echo 0) / 1073741824 ))
  r=$(( c + (v > u ? v - u : 0) )); [ "$a" -lt "$r" ] && echo $a || echo $r; }

run() {  # pct mod keep threads rep
  local pct=$1 mod=$2 keep=$3 t=$4 rep=$5 tag="spark_t${4}_${1}"
  if ls $OUT/runs/${tag}_r${rep}_* >/dev/null 2>&1; then echo "skip $tag r$rep"; return; fi
  local need=12; [ "$pct" = 50 ] && need=20; [ "$pct" = 100 ] && need=35   # Spark spill at 100% was ~26 GB
  if [ "$(free_gb)" -lt $need ]; then echo "$(date -Is) SKIP $tag r$rep: only $(free_gb) GB free, need $need"; return; fi
  rm -rf ~/spark_tmp/*
  echo "$(date -Is) start $tag r$rep (free $(free_gb) GB)"
  local fr=""; [ "$mod" -gt 1 ] && fr="--frac-mod $mod --frac-keep $keep"
  /usr/bin/time -v -o $OUT/time/${tag}_r${rep}.txt timeout 3h \
    bash code/wsl/run_spark.sh $t $MEM --input data/events --users task1/users.parquet --out $OUT \
      --tag $tag --rep $rep --mode core --cluster laptop$t $fr > $OUT/time/${tag}_r${rep}.log 2>&1
  echo "$(date -Is) done  $tag r$rep exit $? $(tail -c 400 $OUT/time/${tag}_r${rep}.log | grep -o '"seconds": [0-9.]*')"
}

for spec in "25 4 1" "50 2 1" "100 1 1"; do
  set -- $spec
  for rep in 1 2 3; do for t in $THREADS; do run $1 $2 $3 $t $rep; done; done
done
rm -rf ~/spark_tmp/*

# Whole-file ingestion test on the laptop (13.86 GB TSV); one run per config.
source code/wsl/env.sh
ING=$OUT/ingest.jsonl; mkdir -p ~/ingest_tmp
if [ ! -s $ING ]; then
  for cfg in "100 1" "400 1" "1000 1" "400 2" "400 4" "400 8"; do
    set -- $cfg; echo "$(date -Is) ingest chunk=$1MB workers=$2"
    python code/02_ingest_bench.py events/events.tsv ~/ingest_tmp $1 0 3600 $2 | tee -a $ING
  done
  for lib in pandas pyarrow; do echo "$(date -Is) naive $lib"; timeout 30m python code/03_naive_load.py events/events.tsv $lib $ING; done
fi
echo "$(date -Is) GRID FINISHED"
