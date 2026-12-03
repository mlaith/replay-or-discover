# Replay or Discover? Music discovery at scale on 351M Last.fm plays

Term project for **YZV411E Big Data Analytics**. When people listen to music, do they mostly look for new
songs or go back to the ones they already know? And when they find a new song, do they come back to it?
We answer this on **351.5 million Last.fm listening events** (55k users, 2005 to 2014), and we study how the
computation scales from one machine (DuckDB, Spark local) to a Spark cluster (Google Cloud Dataproc).

Team: Mhd Laith Alkurdi, Emircan Sarı, Adam Tamboura.

## Key results (all 351M events)

| Question | Result |
|---|---|
| How much listening is new music? | **25.1%** of plays are *discoveries* (first play of a track by that user). Stable at 20.6 to 26.5% per month from 2007 to 2014. |
| Do new songs stick? | Only **20.5%** of discoveries are played again within 7 days (17.9% ignoring re-plays within 30 min). **52.3%** are never played again. |
| Light vs heavy listeners | Lightest quartile: 49.1% discovery, 13.1% replay. Heaviest quartile: 21.7% discovery, 22.1% replay. More discovery goes with less replay. |
| New artist vs known artist | 18.3% of discoveries are by an artist the user never heard before; these are replayed less (17.9% vs 21.0%). |
| Countries | Among countries with at least 100 users, discovery ranges from 18.1% (Indonesia) to 31.5% (Belgium); countries that discover more replay less (r = -0.71). |
| Incomplete histories | 74% of users have a gap over 30 days. The replay rate barely moves with the warm-up length (20.8% with none, 20.5% for 30 to 180 days). |
| Correctness | PySpark and DuckDB give **identical** results on the full data (115 months, 207 countries, every split), and both pass a hand-checked toy test. |

Systems side:

* Loading the 13.86 GB TSV at once with pandas or PyArrow runs out of memory on a 4 GB machine; reading it in
  400 MB byte-range chunks works at about 35 MB/s with 1.4 GB peak RAM. Parquet (zstd) shrinks it to 2.3 GB.
* Full data on a laptop (i9-13900H, 16 threads, 15 GB RAM, WSL2): **Spark 11.3 min** (26 GB spilled) vs
  **DuckDB 37.9 min** (12.6 GB peak, 78 GB spilled). DuckDB wins on small inputs, Spark wins once the data no
  longer fits in memory.

Numbers come from [`results/full/summary.json`](results/full/summary.json) and
[`results/full/parity.txt`](results/full/parity.txt). The write-up is in
[`report/progress_report.tex`](report/progress_report.tex), and a beginner-friendly walkthrough of the whole
project is in [`PROJECT_GUIDE.md`](PROJECT_GUIDE.md).

![Monthly discovery rate](figs/monthly_discovery.png)

## Definitions

* **Discovery**: the first time a user plays a track. Every later play is a **repetition**.
* **7-day replay**: a discovery played again by the same user within 7 days.
* **Warm-up (left censoring)**: each user's first 30 calendar days are skipped, because at the start of a log
  every song looks new.
* **Follow-up (right censoring)**: a discovery counts for the replay rate only if the user's last event is at
  least 7 days later.

## Repository layout

```
code/            final pipeline: ingestion, metric logic (PySpark + DuckDB), tests, plots
  wsl/           laptop setup and run scripts for WSL2 (Ubuntu)
cloud/           Dataproc jobs and workflow generator (see cloud/README.md)
results/
  full/          full-data run: summary.json, parity.txt, logs, per-metric CSVs (Spark + DuckDB)
  sample10_analytics/   same metrics on the 10% user sample
  bench_local_v2.csv, ingest_experiments.jsonl, bench_v1_oldcode.jsonl   benchmark measurements
figs/            figures (PNG + PDF)
report/          LaTeX progress report (IEEE format, compile on Overleaf) + its figures
data/chunk_stats/, data/ingest_summary.json   validation stats from ingestion
task1/users.parquet   user_id -> country (55,190 users)
```

The data itself is **not** in the repository (see below).

## Getting the data

The events come from the *Culture-Aware Music Recommendation Dataset* (Zangerle et al.) on Zenodo:
<https://doi.org/10.5281/zenodo.3477842>. Download `events.tsv` (13.86 GB) and put it at `events/events.tsv`.

Then convert it to Parquet (writes `data/events/`, a 10% user sample in `data/sample/`, and `data/chunk_stats/`):

```
python code/01_ingest_chunks.py events/events.tsv data
```

## How to run

Python 3.10+ and Java 17+ (for Spark):

```
pip install pyarrow duckdb==1.1.3 pyspark pandas matplotlib psutil pytest
```

On Windows, Spark runs most easily inside WSL2: `bash code/wsl/setup_wsl.sh` once, then `source code/wsl/env.sh`.

Run from the project root:

```
# 1. Correctness test (hand-computed 17-row log; both engines must match)
python -m pytest -q code/test_metrics.py

# 2. Analytics on the 10% sample (fast)
spark-submit --master local[4] --driver-memory 8g --py-files cloud/listening_spark.py cloud/spark_job.py \
  --input data/sample --users task1/users.parquet --out results/local --tag sample10 --mode analytics

# 3. Full data, both engines (WSL2; about 50 min on a 16-thread laptop)
bash code/wsl/run_full.sh

# 4. Headline numbers, Spark vs DuckDB parity and Fig. 1
python code/full_results.py --spark results/full/analytics/spark_full --duck results/full/analytics/duck_full \
  --out results/full --fig figs/monthly_discovery
```

DuckDB alone: `python cloud/duckdb_job.py --parquet "data/events/*.parquet" --users task1/users.parquet --out results/local --tag duck_full --threads 4 --mem 8GB --analytics`

See [`code/README.md`](code/README.md) for every script, and [`cloud/README.md`](cloud/README.md) for the
multi-node Dataproc runs (in progress).

`cloud/listening_*.py` are intentional copies of `code/listening_*.py` (Dataproc needs them next to the job files);
keep them identical.

## Status

Done: ingestion, metric logic in two engines, full-data analytics, single-machine benchmarks, progress report.
In progress: multi-node Spark scaling on Google Cloud Dataproc and the final report.
