# Code — Replay or Discover?

Run everything from the project root (`final_project/`). Python 3.10+:
`pip install pyarrow duckdb==1.1.3 pyspark pandas matplotlib psutil pytest` (Spark needs Java 17+).

| File | Purpose |
|---|---|
| `01_ingest_chunks.py` | Validate `events/events.tsv` and convert it to Parquet in 400 MB byte-range chunks (resumable). Output: `data/events/`, `data/sample/` (10% of users, full histories), `data/chunk_stats/`. |
| `02_ingest_bench.py` | Ingestion experiment: throughput + peak RAM for a chunk size / worker count over a fixed time window. |
| `03_naive_load.py` | Naive baseline: load the whole TSV with pandas or PyArrow and record peak RAM / OS kill. |
| `listening_spark.py` | **Metric logic in PySpark** (discovery, repetition, 7-day replay, variants, groups, artist, gaps, warm-up sensitivity). |
| `listening_duckdb.py` | **Same logic in DuckDB SQL** (single-node baseline + cross-check). |
| `test_metrics.py` | Hand-computed 17-row toy log; both engines must reproduce it: `python -m pytest -q code/test_metrics.py` |
| `plot_bench_local.py` | Figure `figs/bench_local.*` from `results/bench_local_v2.csv`. |
| `full_results.py` | Headline numbers (`summary.json`), Spark vs DuckDB parity (`parity.txt`) and Fig. 1 from an analytics run (e.g. `results/full/`). |
| `wsl/` | Laptop setup in WSL2 (`setup_wsl.sh`, `env.sh`) and run wrappers (`run_spark.sh`, `run_duckdb.sh`, `run_full.sh` = full-data run of both engines). |

The runnable jobs (benchmark/analytics run, DuckDB run, cloud ingestion) are in `../cloud/`:
- Local full analytics on the 10% sample:
  `spark-submit --master local[4] --driver-memory 8g --py-files cloud/listening_spark.py cloud/spark_job.py --input data/sample --users task1/users.parquet --out results/local --tag sample10 --mode analytics`
- Same on all data: `--input data/events` (needs a machine with plenty of RAM; Spark spills to disk).
- DuckDB: `python cloud/duckdb_job.py --parquet "data/events/*.parquet" --users task1/users.parquet --out results/local --tag duck_full --threads 4 --mem 8GB --analytics`

`cloud/listening_*.py` must stay identical to the copies here (the cloud jobs need them next to them).
Old first-version scripts are in `../_archive/code/`.
