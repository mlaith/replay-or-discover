# Cloud runs (Google Cloud Dataproc) — run from the Google Cloud SDK Shell (Windows)

## New reproducible suite (generated, not executed here)

The revised generator writes files named `new_*.yaml` so the historical
workflow files and result directories remain untouched. The intended target is
the new project/bucket `projet-replay-or-discover`, in `europe-west1-b`:

```
python gen_workflows.py --bucket gs://projet-replay-or-discover-bda \
  --zone europe-west1-b --preuploaded --sizes 25 --repetitions 1 \
  --profile pilot --extended
```

`--preuploaded` reads `gs://.../preuploaded/events` and
`gs://.../preuploaded/users`; it does not call Zenodo or rewrite the dataset.
Upload the exact local inputs once, preserving the 34 event files:

```
gcloud storage cp data/events/*.parquet gs://projet-replay-or-discover-bda/preuploaded/events/
gcloud storage cp task1/users.parquet gs://projet-replay-or-discover-bda/preuploaded/users/
```

Both Spark and DuckDB then receive these same two prefixes. The generated
`new_wf0_smoke_C3x2.yaml` is independent: it runs only a 1% Spark core job and
a 1% DuckDB core job, has no full validation or analytics, and uses a 1800s
timeout. Add `--include-validation --include-analytics` only for a full
campaign preparation workflow; add `--strict-reference` only when the
verified local 34-file reference dataset is selected. Generate the desired grid with
`--sizes 25,50,100 --repetitions 1,2,3`; use `--include-tuning` explicitly for
the tuning steps. Use `--extended` to add the C4x2/C2x4 comparison (`--paid`
is retained as a compatibility alias).

The result prefix is `results_new/campaign2/`, so this is a second campaign,
not an extension of the historical result tree. Use `--campaign campaign2b`
for another isolated rerun. Historical `wf*.yaml` and result directories are
not overwritten by this generator.

The generated suite uses a 50 GB `pd-balanced` boot disk by default, and a 150
GB `pd-balanced` disk for the SN4 DuckDB workflows. Extended clusters use the
following default disk profile:

| cluster | master | workers | total |
|---|---:|---:|---:|
| C4x2 | 60 GB | 4 × 30 GB | 180 GB |
| C2x4 | 60 GB | 2 × 60 GB | 180 GB |

`--extended-disk-profile 220` changes these to 60 + 4×40 GB and 60 + 2×80
GB. Individual master/worker sizes are also configurable. Spark executor heap
memory is 4×3500m for C4x2 and 2×7000m for C2x4; overheads are explicit and
the generator rejects executor containers that cannot fit the worker machine.
The C2x4 executor overhead is 1536m; this is checked against the n2-standard-4
worker YARN container capacity. The remaining hardware difference is four
n2-standard-2 workers versus two n2-standard-4 workers, plus their corresponding
YARN/Dataproc daemons.
The remaining hardware difference is four n2-standard-2 workers versus two
n2-standard-4 workers, plus their corresponding YARN/Dataproc daemons.

## Parquet protocol

The repository's local PyArrow files were inspected with
`code/inspect_parquet.py`:

| property | local PyArrow dataset |
|---|---|
| files / bytes / rows | 34 / 2,462,513,685 / 351,469,333 |
| codec | ZSTD for all 1,815 column chunks |
| schema | five nullable INT64 columns: `user_id`, `artist_id`, `album_id`, `track_id`, `timestamp` |
| row groups | 363 total; 1–11 per file; 39,105–1,048,576 rows per group |
| encodings | PLAIN, RLE and RLE_DICTIONARY on all column chunks |
| layout | fixed byte-range chunks from PyArrow, hence 34 files with variable row counts |

The historical Cloud ingestion uses `DataFrame.repartition(64)` without a
partition column, so it creates 64 shuffle partitions rather than preserving
the local byte ranges. Its explicit schema is also five LongType columns. The
Spark writer defaults to Snappy unless overridden, which explains why codec
and size are not directly comparable to the local Zstandard files; the new
`fetch_ingest.py` records the effective codec, block/page defaults and observed
file count. Exact Cloud row-group and encoding metadata must be inspected after
copying those files with `code/inspect_parquet.py`; the historical result tree
does not contain the Cloud Parquet files themselves.

Pilot YAML is written under `workflows/campaign2_pilot/`; a complete grid is
written separately under `workflows/campaign2_full/` by using `--profile full`.
The generator honours `--sizes` and `--repetitions`; validation, analytics and
tuning are opt-in. The smoke workflow is independent, uses a 1% toy fraction,
two DuckDB threads on C3x2, and has a configurable 1800s timeout. Every
generated workflow has `dagTimeout: 86400s` and jobs are linked by
`prerequisiteStepIds`. Submit workflows one at a time because quotas are
global; no cluster provisioning or workflow execution is part of the local
validation of this repository.

Campaign 2 uses `gs://projet-replay-or-discover-bda`, project
`projet-replay-or-discover`, region `europe-west1`, and zone `europe-west1-b`.
The local PyArrow 34-file dataset is uploaded to `preuploaded/` once and both
engines receive the same event and user prefixes. Run records carry the
dataset version and campaign. Download results with `gcloud storage cp -r`;
do not delete the bucket when retrieving or comparing results.

Each run record keeps the historical `seconds` and `events_per_s` fields. New
fields distinguish `core_end_to_end_seconds` from
`full_end_to_end_seconds`, alongside `data_staging_seconds` and
`workload_seconds`, with event rates for each. DuckDB cold runs stage into a
unique local directory; warm runs reuse the explicitly named warm directory.
Spark carries the same cold/warm label, but it does not copy GCS data locally.
Both records state the staging/cache policy and that OS/page-cache effects are
not controlled. DuckDB also records peak RSS,
spill size, disk free space and a coarse failure cause.

Everything heavy runs inside Google Cloud as *workflow templates*: Google creates the cluster, runs the
steps one after another, and deletes the cluster at the end (also if a step fails). Your PC only submits
the file; you can close the shell afterwards (`--async`).

## 0. One-time setup (replace YOUR_PROJECT_ID; keep the rest)
```
set PROJECT=YOUR_PROJECT_ID
set REGION=europe-west1
set BUCKET=gs://%PROJECT%-bda
gcloud config set project %PROJECT%
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com
gcloud storage buckets create %BUCKET% --location=%REGION% --uniform-bucket-level-access
cd /d "C:\Users\henry\Desktop\uni4.1\Big Data\final_project\cloud"
gcloud storage cp *.py %BUCKET%/code/
```

## 1. Run the workflows (one at a time on a free trial: max 8 vCPUs at once)
| Order | File | Cluster | What it does | Rough time |
|---|---|---|---|---|
| 1 | wf1_prepare_C3x2.yaml | 1 master + 3 workers | download from Zenodo -> Cloud Storage, Spark TSV->Parquet, full analytics | ~1 h |
| 2 | wf2_grid_C3x2.yaml | 1 master + 3 workers | 25/50/100% x 3 repeats + partition/AQE/cache tuning | ~3 h |
| 3 | wf3_grid_C2x2.yaml | 1 master + 2 workers | 25/50/100% x 3 repeats | ~2 h |
| 4+5 together | wf4_grid_SN4.yaml + wf5_grid_SN2.yaml | single machines (4 and 2 vCPU) | Spark + DuckDB baselines, DuckDB memory limit, parity | ~3-4 h |

Start one:
```
gcloud dataproc workflow-templates instantiate-from-file --file=workflows\wf1_prepare_C3x2.yaml --region=%REGION% --async
```
Check progress (is a cluster still alive? which job is running?):
```
gcloud dataproc clusters list --region=%REGION%
gcloud dataproc jobs list --region=%REGION% --limit=5
```
When `clusters list` is empty, the workflow is finished: start the next one.

## 2. Bring the results home (any time; small files)
```
gcloud storage cp -r %BUCKET%/results "C:\Users\henry\Desktop\uni4.1\Big Data\final_project\cloud_results"
```

## 3. Clean up at the very end (stops all storage costs)
```
gcloud storage rm -r %BUCKET%
```
