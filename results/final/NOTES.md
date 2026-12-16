# Final benchmark results — notes for the report (runs of 14–15 Dec 2026)

All numbers in this folder are made by `python code/summarize_final.py` from the raw records in
`results/bench_laptop/` (laptop) and `cloud_results/` (copy of `gs://yzv411e-bda-2026-bda/results`).
Times are wall-clock seconds of the job (core metrics: discovery, repetition, 7-day replay, with warm-up and
censoring rules). "Median (min–max)" over 3 repeats unless `n` says otherwise. Subsets are by user
(`user_id % 4 == 0` = 25 %, `% 2 == 0` = 50 %), never random rows. 100 % = 351,469,332 events after
dropping the 1970 timestamp outlier, 55,143 users with events.

## Files
| File | What |
|---|---|
| `laptop_spark_grid.csv` | Spark local[T], T = 1/2/4/8/16, 25/50/100 %; median/min/max, events/s, speed-up vs 1 thread, peak RSS, spill |
| `cluster_spark_scaling.csv` | Dataproc: SN2, SN4, C2x2, C3x2 × 25/50/100 %; speed-up vs SN2, executor RSS, shuffle, spill, GC |
| `cluster_tuning_C3x2_50pct.csv` | C3x2 at 50 %: default vs AQE off + 16/64/200 shuffle partitions vs no caching |
| `duckdb_baselines_SN4.csv` | DuckDB (4 threads) on the SN4 machine, 8 GB and 4 GB memory limits; peak RSS, spill; Spark on the same machine for comparison |
| `duckdb_failed_runs.csv` | DuckDB runs that stopped (out of temp-disk space) — a result, see below |
| `ingestion.csv` | Cluster ingestion (Zenodo → GCS, Spark TSV → Parquet) + laptop whole-file chunked reading and naive pandas / PyArrow loads |
| `analytics_parity.csv` | Full analytics on the 3-worker cluster vs the laptop full run: identical counts |
| `consistency_check.csv` | For each subset, every run on every engine/machine gave the same (discoveries, eligible, replayed7) |
| `all_cloud_runs_raw.csv`, `all_laptop_runs_raw.csv` | Every run record, flattened |

## Machines
- **Laptop** ("rog"): Intel i9-13900H (6 P-cores + 8 E-cores, 20 threads), 31.6 GB RAM; runs inside WSL2 Ubuntu 22.04
  which gets 15.8 GB RAM, 20 logical CPUs, NVMe SSD. Spark 4.2.1 local mode, driver heap 10 GB,
  `spark.sql.shuffle.partitions = 4 × threads`, Java 17. DuckDB 1.1.3. Python 3.10.
- **Google Cloud Dataproc**, image 2.2-debian12 (Spark 3.5.3), region europe-west1-b, pd-balanced 60 GB boot disks,
  free-trial account (quota: 12 vCPU, 4 external IPs, 250 GB SSD → only one 4-machine cluster at a time).
  - **C3x2**: master + 3 × n2-standard-2 workers (2 vCPU, 8 GB each) → 3 executors × 2 cores = 6 cores, 3.5 GB executors.
  - **C2x2**: master + 2 × n2-standard-2 workers → 4 cores.
  - **SN4**: one n2-standard-4 (4 vCPU, 16 GB), single node; Spark executor 6 GB, driver 2 GB.
  - **SN2**: one **n2-highmem-2** (2 vCPU, 16 GB), single node; executor 3 GB, driver 2 GB.
  - Cluster default shuffle partitions = 1000 with AQE on (set in `spark_job.py`); tuning runs override this.

## Things the report must mention
1. **SN2 machine type changed.** The plan was n2-standard-2 (8 GB). wf5 was killed twice on it (driver SIGTERM/exit 143,
   memory pressure) — first with executor 3 GB + driver 2 GB, then 2 GB + 1 GB. Dataproc's own daemons (YARN, HDFS,
   agent) take several GB of an 8 GB single node. Switched to n2-highmem-2: **same 2 vCPU**, 16 GB. So SN2 is
   "2 cores, enough memory"; its times are comparable with the others on CPU. Worth a sentence: Spark has a fixed
   per-node memory overhead, so very small single nodes cannot even run the job.
2. **DuckDB memory limit.** The planned 12 GB DuckDB limit on SN4 (16 GB) was OOM-killed at the first step
   (same reason). Re-run with **8 GB** (wf4b) and the planned 4 GB test (wf4c). One 8 GB 50 % repeat was also
   OOM-killed and re-run at the end (see `duckdb_baselines_SN4.csv` `n`).
3. **DuckDB could not finish 100 % on SN4** (8 GB and 4 GB limits) and not 50 % at 4 GB: it spilled to local disk
   until the 32.6 GB of free disk was full ("failed to offload data block … max_temp_directory_size"). Spark on
   the same machine finished 100 % in 2287 s. On the laptop (larger disk) DuckDB did finish full analytics
   (results/full: 61.5 min, 78 GB spill). → One machine with a fast engine is 2.7–5.5× faster than Spark while
   the data fits (25 %/50 %), but its working set grows past one machine's RAM + disk; Spark spreads it.
4. **Full analytics on the 3-worker cluster = laptop exactly** (82,977,789 discoveries, 82,258,480 eligible,
   16,826,972 replayed within 7 days). Every core run (laptop, 4 clusters, DuckDB) gives identical counts per subset.
5. **Ingestion in the cloud**: Zenodo download 471 s (MD5 of the tar.gz matches Zenodo), Spark TSV → Parquet on
   C3x2 434 s, 104 input splits, 351,469,333 rows, 0 duplicates, 1 timestamp before 2005 (the 1970 outlier),
   55,143 users with events (users.tsv has 55,190). Parquet in GCS 6.8 GB (64 files) vs 13.9 GB TSV.
6. **Laptop ingestion (whole 13.9 GB file)**: chunked reading never needs more than ~3.5 GB per worker and scales
   with workers (400 MB chunks: 1 worker 355 s → 8 workers 96 s). Naive pandas and naive PyArrow (load all at
   once) were both **killed by the OS at 15.3 GB** (WSL limit 15.8 GB), after 668 s and 156 s.
   The earlier small-VM table (2 vCPU / 3.9 GB) in the progress report came from a different machine.
7. **Laptop scaling flattens after 8 threads** (1→16 threads: 7.0× at 100 %): 6 P-cores + 8 slower E-cores and the
   shuffle spills to disk (≈17 GB at 16 threads). Clusters keep scaling: 2→4→6 cores = 1×/2.07×/2.86× at 100 %.
   Note C2x2 (4 cores on 2 machines) beat SN4 (4 cores on 1 machine): 1955 s vs 2287 s.
8. **Tuning (C3x2, 50 %)**: AQE off + 64 partitions −29 %, + 200 partitions −26 %, + 16 partitions −6 % (and 8 GB
   spill), no caching +22 % vs default (AQE on, 1000 partitions). Spread of repeats 3–10 %.
9. **Variability**: repeats differ by 2–8 % typically; SN4 25 % (18.6 %) and SN2 50 % (13 %) are the widest.
10. **Laptop interruption**: the laptop was shut down at ~16:00 on 14 Dec; the run in progress (8 threads, 50 %,
    rep 1) left no output and was simply redone. No other laptop run failed (45/45 exit 0).
11. **Cost**: everything ran on the free-trial credit of a second Google account (project `yzv411e-bda-2026`);
    the first account's trial had expired. Budget alert at 450 TRY. Approximate cluster wall time: wf1 1.1 h (4 nodes), wf2 4.9 h (4 nodes),
    wf3 3.3 h (3 nodes), wf5 6.5 h (1 node) + 2 failed tries ~0.7 h, wf4 3.8 h + wf4b/wf4c ~2 h (1 node).
    The bucket `gs://yzv411e-bda-2026-bda` still exists (raw TSV + Parquet + results) — delete it when the report is done:
    `gcloud storage rm -r gs://yzv411e-bda-2026-bda`.
