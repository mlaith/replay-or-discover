# Cloud runs (Google Cloud Dataproc) — run from the Google Cloud SDK Shell (Windows)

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
