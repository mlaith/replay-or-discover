# Replay or Discover? Music discovery at scale on 351M Last.fm plays

Term project for **YZV411E Big Data Analytics**. Team: Mhd Laith Alkurdi, Emircan Sarı, Adam Tamboura.

This README is a walkthrough of everything that has been done, in the order it was done: what each step was
for, where it ran, the exact commands, and what came out. The final write-up is
[`report/final_report.tex`](report/final_report.tex) ([PDF](report/final_report.pdf)). All numbers below are
the final-report numbers.

**Questions.** When people listen to music, do they mostly play new songs or go back to known ones? Do new
songs stick? How sensitive is the answer to incomplete listening histories? And computationally, why does
this need Spark, and how does Spark scale from one machine to a cluster?

---

## Results at a glance

| | Result |
|---|---|
| Discovery rate | **25.1%** of plays (after warm-up) are first plays of a track. Monthly rate stable at 20.6 to 26.5% (2007 to 2014). |
| 7-day replay | **20.5%** of eligible discoveries are played again within 7 days (17.9% ignoring re-plays within 30 min). **52.3%** are never played again. |
| Light vs heavy listeners | Lightest quartile: 49.1% discovery, 13.1% replay. Heaviest: 21.7% discovery, 22.1% replay. |
| New vs known artist | 18.3% of discoveries are by a new artist; replayed less (17.9% vs 21.0%). |
| Countries (≥100 users) | Discovery 18.1% (Indonesia) to 31.5% (Belgium); more discovery goes with less replay (r = −0.71). |
| Incomplete histories | 74% of users have a gap > 30 days. Warm-up 0/30/90/180 days: discovery 26.6/25.1/24.1/23.4%, replay 20.8/20.5/20.5/20.5% (replay is robust). |
| Correctness | Spark and DuckDB give identical results on the full data; laptop, all 4 Dataproc clusters and DuckDB give identical counts on every subset. |
| Loading the raw file | pandas and PyArrow (load all at once) are killed by the OS at 15.3 GB; reading in 400 MB chunks needs ~1.5 GB per worker (355 s on 1 worker, 96 s on 8). |
| Spark vs DuckDB, full data, laptop | Spark 11.3 min (26 GB spill) vs DuckDB 37.9 min (78 GB spill) for the core metrics: Spark 3.4× faster. |
| Laptop scaling | 1 → 16 threads: 4884 s → 693 s, **7.0×** on all users. |
| Cluster scaling | 1 node, 2 cores (4048 s) → master + 3 workers, 6 cores (1416 s): **2.9×**. |
| Tuning | AQE off + 64 shuffle partitions: −29%. No caching: +22%. |
| DuckDB on one 4-vCPU cloud node | 2.7 to 5.5× faster than Spark at 25/50% of users, but **cannot finish 100%** (spill fills the disk). |

---

## Definitions (used everywhere)

* **Discovery**: the first recorded play of a track by a user. Every later play is a **repetition**.
* **7-day replay**: a discovery played again by the same user within 7 × 24 h.
* **Warm-up (left censoring)**: drop events on each user's first 30 UTC calendar days, because at the start of a
  log every song looks new.
* **Eligible (right censoring)**: a discovery counts for the replay rate only if the user's last event is at
  least 7 days later.
* **Subsets** for scaling are always by user (`user_id % m < k`), never random rows, because the metrics need each
  user's full history. `--frac-mod 4 --frac-keep 1` = 25%, `--frac-mod 2 --frac-keep 1` = 50%.
* **Benchmarks**: 3 repeats per configuration, report the median (and min to max).

---

## Environments

| Where | What | Used for |
|---|---|---|
| **Windows laptop** (i9-13900H, 14 cores / 20 threads, 31.6 GB RAM) | Windows itself: Python + Google Cloud SDK Shell | Submitting cloud workflows, copying results |
| **WSL2 Ubuntu 22.04** on the same laptop (15.8 GB RAM, 20 threads, NVMe) | Python 3.10 venv `~/venvs/bda`, PySpark 4.2.1, Java 17, DuckDB 1.1.3, PyArrow, pandas | All local Spark/DuckDB runs (Spark file writes on plain Windows need `winutils.exe`; WSL avoids that) |
| **Google Cloud Dataproc** (europe-west1-b, image 2.2-debian12, Spark 3.5.3) | Clusters created by workflow templates, data in `gs://yzv411e-bda-2026-bda` | Multi-node scaling, tuning, DuckDB-on-one-node baseline |
| Small VM (2 vCPU, 3.9 to 7 GB), early on | Python | First ingestion and single-machine experiments (progress report) |
| Overleaf | IEEEtran | Compiling the reports |

Dataproc clusters (free-trial quota: 12 vCPU, 4 external IPs, 250 GB SSD, so one cluster at a time):

| Name | Machines | Executor cores |
|---|---|---|
| SN2 | 1 × n2-highmem-2 (2 vCPU, 16 GB) | 2 |
| SN4 | 1 × n2-standard-4 (4 vCPU, 16 GB) | 4 |
| C2x2 | master + 2 × n2-standard-2 (2 vCPU, 8 GB) | 4 |
| C3x2 | master + 3 × n2-standard-2 | 6 |

---

## Step 0. Set up the laptop environment (WSL2)

**Aim:** one reproducible Python + Java + Spark + DuckDB environment, no sudo.

```bash
# inside WSL, from the project root (/mnt/c/Users/.../final_project)
bash code/wsl/setup_wsl.sh      # once: creates ~/venvs/bda, installs pyspark, duckdb==1.1.3, pyarrow, pandas,
                                # psutil, pytest, matplotlib, and downloads JDK 17 into ~/.jdks
source code/wsl/env.sh          # every new shell: sets JAVA_HOME, PATH and PYSPARK_PYTHON to the venv
```

Outside WSL the equivalent is `pip install pyarrow duckdb==1.1.3 pyspark pandas matplotlib psutil pytest` plus Java 17+.

---

## Step 1. Get, validate and convert the data

**Aim:** turn the 13.86 GB TSV into compact, columnar Parquet that every later step reads, and check the data.

Data: *Culture-Aware Music Recommendation Dataset* (Zenodo, <https://doi.org/10.5281/zenodo.3477842>).
`events.tsv` has columns `user_id, artist_id, album_id, track_id, timestamp` (Unix seconds). Put it at
`events/events.tsv`. `task1/users.parquet` (user_id → country, 55,190 users, from a teammate) is in the repo.

```bash
python code/01_ingest_chunks.py events/events.tsv data
```

What it does: reads the TSV in 400 MB byte-range chunks (resumable), validates each chunk and writes:
* `data/events/` full Parquet, 34 files, zstd, **2.3 GB** (6× smaller than the TSV)
* `data/sample/` 10% of users (`user_id % 10 == 0`, 5,474 users, 35.8M events) for fast development
* `data/chunk_stats/*.json`, `data/ingest_summary.json` validation stats

Validation result: **351,469,333 rows**, 0 nulls, no exact duplicates, one bad timestamp (value 36 → 1970)
which all code filters out, so 351,469,332 events from 55,143 users, Feb 2005 to Sep 2014.

The data files (`*.tsv`, `*.parquet` except `task1/users.parquet`) are not in git; see `.gitignore`.

---

## Step 2. Ingestion experiment: why chunks (why not pandas)

**Aim:** show that a conventional "load the whole file" approach does not work, and measure chunked reading.

```bash
# chunked TSV -> Parquet over the whole file: chunk size (MB), start offset (GB), time budget (s), workers
python code/02_ingest_bench.py events/events.tsv ~/ingest_tmp 400 0 3600 1
# naive baseline: load everything at once and record peak RAM / OS kill
python code/03_naive_load.py events/events.tsv pandas  results/bench_laptop/ingest.jsonl
python code/03_naive_load.py events/events.tsv pyarrow results/bench_laptop/ingest.jsonl
```

On the laptop these ran as the last part of `code/wsl/run_bench_grid.sh` (configs: chunk 100/400/1000 MB × 1
worker, 400 MB × 2/4/8 workers). Output: `results/bench_laptop/ingest.jsonl` → `results/final/ingestion.csv`.

| Laptop (WSL2, 15.8 GB) | MB/s | Peak RAM | Whole file |
|---|---|---|---|
| pandas, whole file | – | 15.3 GB | killed by OS after 668 s |
| PyArrow, whole file | – | 15.3 GB | killed by OS after 156 s |
| 100 MB chunks | 34.8 | 0.69 GB | 379 s |
| 400 MB chunks | 37.3 | 1.59 GB | 355 s |
| 1000 MB chunks | 40.5 | 3.47 GB | 326 s |
| 400 MB, 2 / 4 / 8 workers | 87.7 / 121.3 / 137.8 | ~1.5 GB per worker | 151 / 109 / 96 s |

On the early 2 vCPU / 3.9 GB VM, pandas and PyArrow were killed at 3.7 GB (after 161 s and 29 s).

---

## Step 3. The metric logic, written twice

**Aim:** compute discovery, repetition and 7-day replay (plus all variants and groupings) correctly and
efficiently, with an independent second implementation to check against.

* `code/listening_spark.py`: PySpark. **Single-shuffle design**: read only needed columns → per-user first/last
  event (small table, broadcast) → **repartition once by (user, track)** and sort by time → one window gives
  `row_number` (1 = discovery) and `lead(timestamp)` (next play) → apply warm-up/eligibility → aggregate per
  user, month, activity quartile, new/known artist, country, delay bucket, warm-up length. The per-play table is
  cached because every analysis reuses it. The 351M rows are shuffled only once.
* `code/listening_duckdb.py`: the same logic in DuckDB SQL (single-node baseline and cross-check).
* `cloud/listening_*.py` are byte-identical copies (Dataproc needs them next to the job files). Keep them identical.

Runners (work both locally and on Dataproc):
* `cloud/spark_job.py --input <parquet> --users <users> --out <dir> --tag <name> [--rep N] [--mode core|analytics]
  [--frac-mod M --frac-keep K] [--cache 0|1] [--warmup 30] [--cluster <label>]`
  `core` = timed core metrics only (benchmarks); `analytics` = everything. Writes a JSON record with runtime and
  Spark REST metrics (executor memory, shuffle, spill, GC) to `<out>/runs/`.
* `cloud/duckdb_job.py --parquet <glob> --users <users> --out <dir> --tag <name> --threads T --mem 8GB
  [--analytics] [--frac-mod M --frac-keep K]`

---

## Step 4. Correctness test

**Aim:** prove both engines implement the definitions exactly.

```bash
python -m pytest -q code/test_metrics.py
```

A hand-computed 17-row toy log covering warm-up, duplicates, the 1970 outlier, right censoring, 30-minute
re-plays, new artists and countries. Both engines must reproduce the hand-computed values. Passes on both.

---

## Step 5. First results on the 10% sample

**Aim:** develop and sanity-check the analytics quickly before spending hours on the full data.

```bash
spark-submit --master local[4] --driver-memory 8g --py-files cloud/listening_spark.py cloud/spark_job.py \
  --input data/sample --users task1/users.parquet --out results/local --tag sample10 --mode analytics
```

Output in `results/sample10_analytics/`. Spark == DuckDB exactly on the sample, and the headline rates were
within 0.5 percentage points of the later full-data values (discovery 24.9%, replay 20.9%). The early
single-machine benchmark on a 2 vCPU / 7 GB VM (`results/bench_local_v2.csv`, `figs/bench_local.*`) also came
from this phase: DuckDB memory grew roughly linearly (1.7 / 3.1 / 5.0 GB at 2.5 / 5 / 10% of users). This is
what the progress report was first built on.

---

## Step 6. Full-data analytics on the laptop: Spark vs DuckDB

**Aim:** get the real (all 351M events) results, check the two engines agree on all data, and compare them.

```bash
# inside WSL
bash code/wsl/run_full.sh
```

What it runs:
1. `run_spark.sh 16 10g ... --tag spark_full --mode analytics` → Spark `local[16]`, 10 GB driver heap,
   64 shuffle partitions, spill dir `~/spark_tmp`, wrapped in `/usr/bin/time -v` for peak RAM.
2. `run_duckdb.sh ... --tag duck_full --threads 16 --mem 10GB --analytics` → DuckDB with a 10 GB memory limit.
Logs: `results/full/spark_full.log`, `results/full/duck_full.log`. Per-metric CSVs: `results/full/analytics/`.

Then the headline numbers, the parity check and Fig. 1:

```bash
python code/full_results.py --spark results/full/analytics/spark_full --duck results/full/analytics/duck_full \
  --out results/full --fig figs/monthly_discovery
```

→ `results/full/summary.json` (all headline numbers), `results/full/parity.txt`
(`ALL IDENTICAL: True`: 115 months, 207 countries, replay, delay, active and artist splits), `figs/monthly_discovery.*`.

| Full data, laptop (16 threads) | Spark (10 GB heap) | DuckDB (10 GB limit) |
|---|---|---|
| Core metrics | 11.3 min | 37.9 min |
| Whole job (all analyses) | 24.5 min | 61.5 min |
| Spilled to disk | 26 GB | 78 GB |
| Peak RAM | 11.9 GB | 12.6 GB |
| Throughput (core) | 518k events/s | 155k events/s |

The progress report (`report/progress_report.tex`) was then redone with these full-data numbers.

---

## Step 7. Laptop scaling grid (Spark local mode)

**Aim:** measure how Spark scales with cores and input size on one machine.

```bash
# inside WSL, runs unattended for ~1.5 days; resumable (a run whose JSON exists is skipped)
nohup bash code/wsl/run_bench_grid.sh > results/bench_laptop/grid.log 2>&1 &
```

What it does: for 25/50/100% of users × threads 1/2/4/8/16 × 3 repeats (45 runs), calls
`run_spark.sh T 10g --mode core --tag spark_tT_<pct>` under `timeout 3h` and `/usr/bin/time -v`, and checks free
disk first (WSL's virtual disk lives on C:, 100% needs ~35 GB for spill). Afterwards it runs the Step 2
ingestion tests. Raw output: `results/bench_laptop/{runs,time,grid.log,ingest.jsonl}`.
All 45 runs exited 0 (one run in progress during a laptop shutdown was simply redone).

All users (`results/final/laptop_spark_grid.csv`):

| Threads | Time (s) | Speed-up | Efficiency |
|---|---|---|---|
| 1 | 4884 | 1.0× | 100% |
| 2 | 2388 | 2.0× | 102% |
| 4 | 1363 | 3.6× | 90% |
| 8 | 891 | 5.5× | 69% |
| 16 | 693 | 7.0× | 44% |

* Speed-up at 16 threads grows with input: 5.6× (25%), 6.2× (50%), 7.0× (100%), since fixed costs matter less.
* At 16 threads: 166 / 345 / 693 s for 25 / 50 / 100%, close to linear in the number of events.
* Flattens after 8 threads: only 6 performance cores, and the shuffle spills ~17 GB, so memory and SSD bandwidth
  become the limit. Repeats differ by 1 to 21% (median 9%).

Figure: `figs/bench_laptop.png` / `report/figs/bench_laptop.pdf`.

---

## Step 8. Multi-node Spark on Google Cloud Dataproc

**Aim:** the proposal feedback requires a real multi-node run: compare workers, machine types, partitions,
caching; 3 repeats; report memory. Details and exact Windows commands: [`cloud/README.md`](cloud/README.md).

### 8.1 One-time setup (Google Cloud SDK Shell on Windows)

```
set PROJECT=yzv411e-bda-2026
set REGION=europe-west1
set BUCKET=gs://%PROJECT%-bda
gcloud config set project %PROJECT%
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com
gcloud storage buckets create %BUCKET% --location=%REGION% --uniform-bucket-level-access
cd cloud
gcloud storage cp *.py %BUCKET%/code/                                   # upload jobs + metric logic
python gen_workflows.py --bucket %BUCKET% --zone europe-west1-b         # writes workflows/*.yaml
```

`gen_workflows.py` writes one **workflow template** per experiment. Each template creates its own cluster, runs
its steps one after another, and deletes the cluster at the end (also on failure), so nothing is left running.

### 8.2 Run the workflows (one at a time because of the quota)

```
gcloud dataproc workflow-templates instantiate-from-file --file=workflows\wf1_prepare_C3x2.yaml --region=%REGION% --async
gcloud dataproc clusters list --region=%REGION%      # empty list = workflow finished, start the next
gcloud dataproc jobs list --region=%REGION% --limit=5
```

| Workflow | Cluster | Steps | Wall time |
|---|---|---|---|
| `wf1_prepare_C3x2` | C3x2 | `fetch_ingest.py`: stream Zenodo → GCS (471 s, MD5 matches), Spark TSV → Parquet (434 s, 351,469,333 rows, 6.8 GB); then full analytics (24 min core, 39 GB shuffle) | 1.1 h |
| `wf2_grid_C3x2` | C3x2 | 25/50/100% × 3 repeats + tuning at 50%: AQE off with 16/64/200 partitions, cache off | 4.9 h |
| `wf3_grid_C2x2` | C2x2 | 25/50/100% × 3 | 3.3 h |
| `wf4_grid_SN4` | SN4 | Spark 25/50/100% × 3 (+ DuckDB, which failed at 12 GB limit) | 3.8 h |
| `wf4b_duck_SN4`, `wf4c_duck_rest_SN4` | SN4 | DuckDB 4 threads with 8 GB and 4 GB limits | ~2 h |
| `wf5_grid_SN2` | SN2 | Spark 25/50/100% × 3 | 6.5 h |

Tuning steps pass Spark properties in the YAML, e.g. `spark.sql.adaptive.enabled: 'false'`,
`spark.sql.shuffle.partitions: '64'`; the no-cache run uses `--cache 0`. Cluster default is AQE on with 1000
shuffle partitions. The chain of starts and ends is logged in `cloud_results/chain.log`.

What went wrong and how it was fixed (these are results too):
* **Quota**: starting two clusters at once failed (`IN_USE_ADDRESSES`, `SSD_TOTAL_GB`), so workflows were chained.
* **SN2**: on an n2-standard-2 (8 GB) the driver was killed twice; Dataproc's own daemons leave too little memory.
  Switched to n2-highmem-2 (same 2 vCPU, 16 GB).
* **DuckDB on SN4**: the planned 12 GB limit was OOM-killed; reran with 8 GB (wf4b) and 4 GB (wf4c). At 100%
  (and 50% at 4 GB) DuckDB filled the 32.6 GB of free disk with spill and stopped.

### 8.3 Bring results home

```
gcloud storage cp -r %BUCKET%/results cloud_results
```

### 8.4 Cluster results

All users, median of 3 (`results/final/cluster_spark_scaling.csv`):

| Cluster | Executor cores | Time (s) | Speed-up vs SN2 |
|---|---|---|---|
| SN2, 1 node n2-highmem-2 | 2 | 4048 | 1.0× |
| SN4, 1 node n2-standard-4 | 4 | 2287 | 1.8× |
| C2x2, master + 2 workers | 4 | 1955 | 2.1× |
| C3x2, master + 3 workers | 6 | 1416 | 2.9× |

* C3x2 at 25/50/100%: 470 / 795 / 1416 s, almost linear in input size. Repeats differ by 2 to 6%.
* 4 cores on 2 machines (C2x2) beat 4 cores on 1 machine (SN4) by 15%: each worker brings its own memory and disk.
* Full analytics on C3x2 = laptop exactly (82,977,789 discoveries, 82,258,480 eligible, 16,826,972 replayed).

Tuning, C3x2, 50% of users (`results/final/cluster_tuning_C3x2_50pct.csv`):

| Setting | Time (s) | vs default |
|---|---|---|
| Default (AQE on, 1000 partitions, cache on) | 795 | – |
| AQE off, 64 partitions | 567 | −29% |
| AQE off, 200 partitions | 591 | −26% |
| AQE off, 16 partitions | 749 | −6% (8 GB spill, too few tasks) |
| Cache off | 967 | +22% |

DuckDB vs Spark on the same SN4 node (`results/final/duckdb_baselines_SN4.csv`, `duckdb_failed_runs.csv`):

| Users | DuckDB 8 GB | Spill | DuckDB 4 GB | Spark |
|---|---|---|---|---|
| 25% | 132 s | 6.9 GB | 197 s | 720 s |
| 50% | 464 s | 27.2 GB | disk full | 1246 s |
| 100% | disk full | > 32.6 GB | disk full | 2287 s |

Takeaway: while the data fits one machine, DuckDB is faster; past that, Spark keeps working and scales out.

Figure: `figs/bench_cluster.png` / `report/figs/bench_cluster.pdf`.

---

## Step 9. Summarize, plot, write the report

**Aim:** turn every raw run record into tidy tables and the report figures.

```bash
python code/summarize_final.py                        # results/bench_laptop + cloud_results -> results/final/*.csv
python code/plot_final.py results/final report/figs   # bench_laptop.* and bench_cluster.* figures
```

`results/final/NOTES.md` explains every CSV and lists the caveats the report mentions. `consistency_check.csv`
confirms every run on every engine/machine gave the same (discoveries, eligible, replayed) per subset.
`code/status_page.py` built `results/status/index.html`, a status page used to monitor the long runs.

The final report (`report/final_report.tex`, IEEE format, compile on Overleaf with `report/figs/`) covers problem,
data, why Spark, method, correctness, listening results, systems results, limitations.

---

## Repository layout

```
code/                 ingestion, metric logic (Spark + DuckDB), tests, summaries, plots
  wsl/                laptop setup (setup_wsl.sh, env.sh) and runners (run_spark.sh, run_duckdb.sh,
                      run_full.sh, run_bench_grid.sh)
cloud/                Dataproc jobs (spark_job.py, duckdb_job.py, fetch_ingest.py), gen_workflows.py,
  workflows/          the workflow templates that were actually run (wf1 to wf7; wf6/wf7 were generated, not run)
cloud_results/        results copied from the bucket (run records, C3x2 full analytics, chain.log)
results/
  full/               laptop full-data run: summary.json, parity.txt, logs, per-metric CSVs
  bench_laptop/       laptop grid: per-run JSON, time -v output, logs, ingest.jsonl
  final/              tidy tables for the final report + NOTES.md
  sample10_analytics/ 10% sample results; bench_local_v2.csv, ingest_experiments.jsonl: early experiments
figs/                 figures (PNG + PDF)
report/               final_report.tex/.pdf, progress_report.tex, figs/
data/chunk_stats/, data/ingest_summary.json   ingestion validation stats
task1/users.parquet   user_id -> country
```

## Open items

* Delete the bucket when the report is final (it still holds the TSV, Parquet and results):
  `gcloud storage rm -r gs://yzv411e-bda-2026-bda`
