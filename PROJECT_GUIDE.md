# Project guide: "Replay or Discover?" (YZV411E Big Data Analytics)

A beginner-friendly walkthrough of the whole project: what we ask, what data we use, what has been done,
what is left, and what the Big Data words mean. Updated as each step finishes.

*Last updated: 2026-11-29.*

---

## 1. The goal in one minute

Every time someone on Last.fm plays a song, a small record is saved: *who* played *which track* *when*.
We have 351 million of these records. From them we answer three questions about each listener:

| Question | What we measure | Example |
|---|---|---|
| **Discovery**: how often do people play something new? | A *discovery* is the **first** time a user plays a track. Discovery rate = discoveries / all plays. | Ana plays songs A, B, A, C, A → discoveries are the first A, B and C → 3 of 5 plays = 60%. |
| **Repetition**: how often do they go back to old songs? | Every play that is not a discovery is a *repetition*. | In the example, the 2nd and 3rd A are repetitions (40%). |
| **7-day replay**: does a new song "stick"? | A discovery is *replayed* if the same user plays the same track again **within 7 days**. Replay rate = replayed discoveries / eligible discoveries. | Ana discovers B on Monday and plays it again on Friday → replayed. If the next play is 3 weeks later → not replayed. |

We also compare groups of listeners (light vs. heavy users, countries, new artist vs. known artist), and
the second half of the project is about the **systems** side: why this data needs Big Data tools and how
Spark speeds up when we give it more cores or machines.

### Two fairness rules (censoring)
A log only shows a *window* of each person's life, which can fool the metrics:

* **Warm-up (left censoring).** When a user's log begins, *every* song looks new, even old favourites.
  So we ignore each user's first **30 calendar days** (UTC) when computing rates.
* **Follow-up (right censoring).** If a discovery happens 2 days before the user's log ends, we cannot
  know whether they would replay it within 7 days. So a discovery counts for the replay rate only if the
  user's last event is **at least 7 days later**. These are the *eligible* discoveries.

Extra checks (variants): replay *ignoring* re-plays within 30 minutes (same listening session or a double
record), and replay only for discoveries after which the user was actually active during the next week.

---

## 2. The data

* **Source:** Culture-Aware Music Recommendation Dataset (Zangerle et al.), Zenodo
  DOI 10.5281/zenodo.3477842, file `events/events.tsv` (Last.fm, 2005-2014).
* **Size:** 13.86 GB of text, **351,469,333 rows**. Too big to load comfortably into the RAM of a normal
  laptop with pandas (see section 3, step 2).
* **Columns:** `user_id`, `artist_id`, `album_id`, `track_id`, `timestamp` (Unix seconds = seconds since
  1 Jan 1970 UTC).
* **Users file:** `task1/users.parquet` (from our teammate): `user_id`, `country`; 55,190 users in
  208 countries.
* **Cleaning:**
  * 0 missing values.
  * 1 bad timestamp (value 36 → year 1970) → removed. The code keeps only 2005-01-01 to 2015-01-01.
  * All other events lie between Feb 2005 and Sep 2014.
  * Exact duplicates (same user, track and second) are dropped by the code (none found in the sample).
* **Formats on disk:**
  * `data/events/`: the full data as Parquet (34 files, 2.3 GB, i.e. 6x smaller than the text).
  * `data/sample/`: a **10% sample by user** (users with `user_id % 10 == 0`, 5,474 users, 35.8M events).
    We sample *users*, not random rows, because the metrics need each user's complete history.

---

## 3. What has been done so far (and what it showed)

### Step 1: Validation
Counted rows, nulls, bad timestamps and the date range (numbers above). Result: the data is clean apart
from one outlier.

### Step 2: Ingestion experiment ("why do we need chunks?")
On a small cloud VM (2 vCPU, 3.9 GB RAM) we tried to read the 13.86 GB file in different ways:

| Method | Speed | Peak RAM | Result |
|---|---|---|---|
| pandas, whole file at once | - | 3.7 GB | killed by the OS (out of memory) after 161 s |
| PyArrow, whole file at once | - | 3.7 GB | killed after 29 s |
| Chunks of 100 MB | 32.5 MB/s | 0.44 GB | whole file in ~407 s |
| Chunks of 400 MB | 35.0 MB/s | 1.37 GB | ~378 s |
| Chunks of 1000 MB | 34.8 MB/s | 3.24 GB | ~379 s (close to the RAM limit) |
| 400 MB chunks, 2 workers in parallel | 42.6 MB/s | 2.73 GB | ~310 s (1.22x faster) |

**Lesson:** reading in pieces makes the job fit in memory; the chunk size controls memory, not speed.

### Step 3: The metrics, written twice
* `code/listening_spark.py`: the logic in **PySpark**.
* `code/listening_duckdb.py`: the same logic in **DuckDB SQL**.
* Design trick: the data is shuffled **once** by (user, track). After that, one window function gives
  each play its rank (rank 1 = discovery) and the time of the next play (to test the 7-day replay).

### Step 4: Correctness
* `code/test_metrics.py`: a 17-row toy log with hand-computed answers (warm-up, duplicates, the 1970
  outlier, censoring, 30-minute replays, new artists, countries). **Both engines pass.**
* On the 10% sample, Spark and DuckDB give **exactly the same numbers** (all counts, 114 months,
  76 countries).

### Step 5: First results on the 10% sample
* 24.9% of plays are discoveries (monthly rate 20-28% from 2007 to 2014).
* 8,307,148 eligible discoveries; **20.9% replayed within 7 days** (18.3% if re-plays within 30 min are
  ignored); 52.3% are never played again.
* Light listeners (quartile Q1) discover more (49.5% of plays) but replay less (12.6%) than heavy
  listeners (Q4: 21.2% and 22.9%).
* 18.0% of discoveries are of a completely new artist; these are replayed less (18.2% vs 21.5%).
* Warm-up 0/30/90/180 days → discovery 26.3/24.9/23.9/23.2%, replay 21.3/20.9/20.9/20.9%
  (replay is robust; discovery is inflated without warm-up, as expected).
* Gaps: 74% of users have a break > 30 days (45% > 90 days). For 3.5% of eligible discoveries the user
  was inactive the next week (their replay rate 7.2% vs 21.4%), so gaps lower the overall rate only a bit.
* Countries (≥ 50 users): discovery from 18% (Brazil) to 32% (Japan, Turkey).

### Step 6: Single-machine benchmark (2 vCPU, 7 GB VM)

| Users | Spark 1 thread | Spark 2 threads | Speed-up | DuckDB 1 thread | DuckDB peak RAM |
|---|---|---|---|---|---|
| 2.5% | 44.9 s | 33.1 s | 1.36x | 10.0 s | 1.7 GB |
| 5% | 77.1 s | 53.0 s | 1.45x | 18.6 s | 3.1 GB |
| 10% | 131.8 s | 83.2 s | 1.58x | 43.0 s | 5.0 GB |

**Lesson:** on one small machine DuckDB is faster, but its memory grows with the data (it would need
tens of GB for 100%), while Spark gains more from parallelism as the data grows. Earlier tests: Spark's
default 200 shuffle partitions was 71% slower than 16 on small inputs; turning caching off doubled the
runtime.

### Step 7: Progress report
`report/progress_report.tex` (2-page IEEE format) was first written with the 10% numbers (redone with
full data in step 10).

### Step 8: Laptop setup (2026-11-29)
* Laptop: Intel i9-13900H (14 cores / 20 threads), 31.6 GB RAM, ~115 GB free disk, Windows 11.
* Spark on plain Windows needs extra Hadoop files, so we run everything in **WSL2 Ubuntu 22.04**
  (WSL gets 20 threads and 15 GB of the RAM by default).
* Installed without admin rights: a Python venv `~/venvs/bda` (PySpark 4.2.1, DuckDB 1.1.3, PyArrow,
  pandas, pytest, matplotlib) and Java 17 in `~/.jdks`. Script: `code/wsl/setup_wsl.sh`.
* `code/test_metrics.py`: **2 passed** (Spark and DuckDB both reproduce the toy log).
* Check run: Spark with 16 threads on the 10% sample took **3 min** (core 72 s + extras 63 s) and gave
  exactly the same counts as before (8,307,148 eligible, 1,734,446 replayed).

How to run things on the laptop (from the project folder, inside WSL):
```
source code/wsl/env.sh                       # Java + Python paths
python -m pytest -q code/test_metrics.py     # correctness test
bash code/wsl/run_spark.sh 16 10g --input data/events --users task1/users.parquet \
     --out results/full --tag spark_full --mode analytics
bash code/wsl/run_duckdb.sh --parquet "../data/events/*.parquet" --users ../task1/users.parquet \
     --out ../results/full --tag duck_full --threads 16 --mem 10GB --analytics
```

### Step 9: Full-data analytics, all 55,143 users (2026-11-29)
Both engines ran on all 351,469,332 cleaned events on the laptop (WSL2, 16 threads, 15 GB RAM).

| | Spark (16 threads, 10 GB heap) | DuckDB (16 threads, 10 GB limit) |
|---|---|---|
| Core metrics | 11.3 min | 37.9 min |
| Whole job (with extra analyses) | 24.5 min | 61.5 min |
| Spilled to disk | 26 GB | 78 GB |
| Peak RAM | 11.9 GB (process) | 12.6 GB |

* **Parity: identical.** Replay totals, all 115 months, delay buckets, active/inactive split,
  new/known artist and all 207 countries match exactly (`results/full/parity.txt`).
* **Lesson:** on the small samples DuckDB was faster; once the data no longer fits in memory it spills a
  lot and Spark becomes ~3.4x faster on the same machine.
* Watch-out found: country code `NA` (Namibia) is read as "missing" by pandas; `code/full_results.py`
  reads CSVs with `keep_default_na=False`.

Full-data results (`results/full/summary.json`):
* 331.2M plays after warm-up; **25.1% are discoveries** (monthly 20.6-26.5% in 2007-2014).
* 82,258,480 eligible discoveries; **20.5% replayed within 7 days** (17.9% excluding ≤ 30 min);
  52.3% never played again.
* Q1 light vs Q4 heavy listeners: discovery 49.1% vs 21.7%, replay 13.1% vs 22.1%.
* New-artist discoveries 18.3%; replay 17.9% (new artist) vs 21.0% (known artist).
* Warm-up 0/30/90/180 days → discovery 26.6/25.1/24.1/23.4%, replay 20.8/20.5/20.5/20.5%.
* 74% of users have a gap > 30 days (45% > 90 days); 3.6% of eligible discoveries had no activity in the
  next week (replay 7.2% vs 21.0%).
* Countries with ≥ 100 users (46): discovery from 18.1% (Indonesia), 18.9% (Brazil) to 31.5%
  (Belgium); countries that discover more replay less (correlation -0.71). Note: 61 users say they are in
  Antarctica (AQ), so self-reported countries are not fully reliable.
* The sample estimates were close: overall discovery and replay differ by < 0.5 percentage points.

### Step 10: Progress report redone with full data (2026-11-29)
`report/progress_report.tex` now uses the full-data numbers, the parity result and the laptop full-data
run; Fig. 1 (`report/figs/monthly_discovery.pdf`) was regenerated from all users. The old 10% version is
kept as `report/progress_report_sample10_version.tex`. `progress_report_PREVIEW.pdf` is now out of date:
compile on Overleaf (with the real IEEEtran class) to check it is still 2 pages.

---

## 4. What is still to do, and why

1. ~~Full-data analytics + Spark/DuckDB parity~~ **done** (step 9).
2. ~~Redo the progress report with full data~~ **done** (step 10); fill in the third member's name/ID
   and the task split, compile on Overleaf, submit.
3. **Benchmarks on the laptop** (Spark with 1/2/4/8 threads on 25/50/100% of users; DuckDB memory).
   *Why:* shows how runtime grows with data and shrinks with cores.
4. **Multi-node Spark on Google Cloud Dataproc** (1 master + 2 or 3 workers vs. single machines).
   *Why:* the instructor's feedback on our proposal **requires a multi-node run**: compare workers,
   partitions, shuffle, caching and machine types, 3 repeats each, report memory, check cloud quotas.
   This costs a little money (estimated $1.5-3), so it needs an explicit OK first.
5. **Final report** (~6 pages, IEEE): motivation, data, method, correctness, results, scaling, discussion
   of incomplete histories, limitations.

---

## 5. Glossary

**Big Data.** Data too large or too fast for the usual tools on one computer. *Example:* our 13.86 GB file
crashes pandas on a 4 GB machine.

**Parquet.** A compressed, column-by-column file format. Reading only `user_id` and `timestamp` skips the
other columns. *Example:* our 13.86 GB TSV becomes 2.3 GB of Parquet.

**Chunked processing.** Reading a big file piece by piece so only one piece is in RAM at a time.
*Example:* 400 MB chunks used 1.37 GB of RAM instead of crashing.

**Apache Spark.** A framework that splits data into pieces and processes them in parallel on many cores
or many machines. *Example:* with 2 threads instead of 1, our job ran 1.58x faster on the 10% sample.

**PySpark.** Spark's Python interface. *Example:* `df.groupBy("user_id").count()`.

**DuckDB.** A fast SQL database that runs inside one Python process on one machine (no server, no
cluster). *Example:* it computed the 10% results in 43 s on one thread. It is our single-machine baseline.

**Partition.** One slice of a Spark dataset; each core works on one partition at a time.
*Example:* 16 shuffle partitions = the data is split into 16 groups after a shuffle.

**Shuffle.** Moving rows between partitions (or machines) so that all rows with the same key end up
together. It is the most expensive step. *Example:* to find a user's first play of a track, all plays of
that (user, track) must be in the same partition, so we shuffle by (user, track) once.

**Window function.** A calculation over a group of related rows that keeps every row (unlike `GROUP BY`).
*Example:* `row_number()` over plays of the same (user, track) ordered by time: row 1 is the discovery;
`lead(timestamp)` gives the time of the next play.

**Caching.** Keeping an intermediate result in memory so later steps reuse it instead of recomputing it.
*Example:* without caching, our Spark job took about twice as long.

**Lazy evaluation.** Spark only plans the work until a result is actually requested (e.g. `.collect()`).
*Example:* writing `filter` and `groupBy` takes no time; `toPandas()` triggers the computation.

**AQE (Adaptive Query Execution).** Spark re-plans a query while it runs using real sizes, e.g. merging
tiny partitions. *Example:* with AQE on, Spark can turn 200 small shuffle partitions into a few bigger ones.

**Broadcast join.** Sending a small table to every worker instead of shuffling the big table.
*Example:* the per-user table (55k rows) is broadcast and joined to 351M events.

**Spill.** When data does not fit in memory, the engine temporarily writes it to disk. Slower, but it does
not crash. *Example:* DuckDB spilled ~1.4 GB at 10% with a 4 GB limit.

**Cluster / node.** A cluster is a group of computers working together; each computer is a node.
*Example:* 1 master node + 3 worker nodes.

**Driver / executor.** The driver is the Spark program that plans the work; executors are worker
processes that run the tasks. *Example:* on Dataproc the driver runs on the master, executors on workers.

**Local mode / threads.** Spark running on one computer, using N threads as N "workers".
*Example:* `local[4]` = Spark on this laptop with 4 parallel threads.

**Speed-up.** Old runtime / new runtime. *Example:* 131.8 s → 83.2 s = 1.58x.
**Parallel efficiency** = speed-up / number of cores (1.58 / 2 = 79%).

**Throughput.** Work per second. *Example:* events/s or MB/s.

**Peak memory (RSS).** The most RAM a process used at any moment. *Example:* DuckDB peaked at 5.0 GB.

**Google Cloud Dataproc.** Google's managed Spark service: it creates a cluster of VMs with Spark
installed, runs the job and can delete the cluster. *Example:* a workflow template creates a 3-node
cluster, runs our benchmark and deletes it.

**vCPU / quota.** A vCPU is one virtual core in the cloud; a quota is the maximum the account may use.
*Example:* the free trial allows at most 8 vCPUs at once.

**Censoring.** Not seeing the full picture because the log starts late or ends early (see section 1).

**WSL2.** Windows Subsystem for Linux: a real Linux running inside Windows. *Example:* we run Spark there
because Spark on plain Windows needs extra Hadoop files.

---

## 6. Where things are

| Path | What |
|---|---|
| `CLAUDE.md` | Technical handover notes |
| `code/` | Final code; `code/README.md` explains each file |
| `code/wsl/` | Laptop (WSL2) setup and run scripts |
| `cloud/` | Spark/DuckDB job scripts and Dataproc setup |
| `data/` | Parquet data (full + 10% sample) |
| `results/` | Result CSVs and benchmark logs |
| `report/` | Progress report (LaTeX + figures) |
| `_archive/` | Old first versions, not used |
