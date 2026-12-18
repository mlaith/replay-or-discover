"""Generate Dataproc workflow templates (one managed cluster each; steps run strictly one after another,
cluster is deleted automatically at the end, even if a step fails).

usage: python gen_workflows.py --bucket gs://my-bucket --zone europe-west1-b [--paid] [--outdir workflows]

Cluster set (free-trial safe: every cluster <= 8 vCPUs, run them one at a time):
  SN2   1 node  n2-standard-2  (master runs the executor)   ->  2 executor cores
  SN4   1 node  n2-standard-4                               ->  4 executor cores, 16 GB (DuckDB baseline too)
  C2x2  master n2-standard-2 + 2 workers n2-standard-2      ->  4 executor cores on 2 machines
  C3x2  master n2-standard-2 + 3 workers n2-standard-2      ->  6 executor cores on 3 machines (8 vCPU total)
  --paid adds C4x2 (8 cores on 4 machines) and C2x4 (8 cores on 2 bigger machines): needs > 8 vCPU quota.
"""
import argparse, os, yaml


class NoAlias(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--zone", default="europe-west1-b")
ap.add_argument("--paid", action="store_true")
ap.add_argument("--outdir", default="workflows")
a = ap.parse_args()
B = a.bucket.rstrip("/")
CODE, OUT = f"{B}/code", f"{B}/results"
PQ, USERS = f"{B}/parquet/events", f"{B}/parquet/users"
SIZES = [(4, 1, "25"), (2, 1, "50"), (1, 1, "100")]   # user_id % mod < keep
REPS = (1, 2, 3)

CLUSTERS = {
    #        workers, worker type,      master type,    exec cores, exec mem, n executors
    "SN2":  (0, None,            "n2-highmem-2",  2, "3g",    1),   # n2-standard-2 (8 GB) driver was OOM-killed twice
    "SN4":  (0, None,            "n2-standard-4", 4, "6g",    1),   # leave room for Dataproc daemons
    "C2x2": (2, "n2-standard-2", "n2-standard-2", 2, "3500m", 2),
    "C3x2": (3, "n2-standard-2", "n2-standard-2", 2, "3500m", 3),
    "C4x2": (4, "n2-standard-2", "n2-standard-2", 2, "3500m", 4),
    "C2x4": (2, "n2-standard-4", "n2-standard-2", 4, "9g",    2),
}


def cluster_cfg(name):
    nw, wtype, mtype, cores, mem, nexe = CLUSTERS[name]
    disk = {"bootDiskType": "pd-balanced", "bootDiskSizeGb": 60}
    props = {
        "spark:spark.dynamicAllocation.enabled": "false",
        "spark:spark.executor.instances": str(nexe),
        "spark:spark.executor.cores": str(cores),
        "spark:spark.executor.memory": mem,
        "spark:spark.driver.memory": "2g" if not nw else "3g",
        "spark:spark.executor.processTreeMetrics.enabled": "true",
        "spark:spark.sql.session.timeZone": "UTC",
    }
    cfg = {"gceClusterConfig": {"zoneUri": a.zone, "internalIpOnly": False},
           "masterConfig": {"numInstances": 1, "machineTypeUri": mtype, "diskConfig": disk},
           "softwareConfig": {"imageVersion": "2.2-debian12", "properties": props}}
    if nw:
        cfg["workerConfig"] = {"numInstances": nw, "machineTypeUri": wtype, "diskConfig": disk}
    else:
        props["dataproc:dataproc.allow.zero.workers"] = "true"
    return {"managedCluster": {"clusterName": f"bda-{name.lower()}", "config": cfg}}


def spark_step(name, args, props=None):
    return {"pysparkJob": {"mainPythonFileUri": f"{CODE}/spark_job.py",
                           "pythonFileUris": [f"{CODE}/listening_spark.py"],
                           "args": ["--input", PQ, "--out", OUT, "--cluster", name] + args,
                           **({"properties": props} if props else {})}}


def duck_step(name, args):
    return {"pysparkJob": {"mainPythonFileUri": f"{CODE}/duckdb_job.py",
                           "pythonFileUris": [f"{CODE}/listening_duckdb.py"],
                           "args": ["--parquet", PQ, "--users", USERS, "--out", OUT, "--cluster", name] + args,
                           "properties": {"spark.driver.memory": "512m"}}}  # Spark only launches the script


def core_grid(name, label="spark"):
    steps = []
    for r in REPS:
        for mod, keep, pct in SIZES:
            sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
            steps.append((f"{label}-{pct}-r{r}",
                          spark_step(name, ["--tag", f"{name}_{label}_{pct}", "--rep", str(r)] + sub)))
    return steps


def write(fname, name, steps):
    jobs, prev = [], None
    for sid, body in steps:
        j = {"stepId": sid, **body}
        if prev:
            j["prerequisiteStepIds"] = [prev]
        jobs.append(j); prev = sid
    doc = {"placement": cluster_cfg(name), "jobs": jobs}
    path = os.path.join(a.outdir, fname)
    with open(path, "w") as f:
        yaml.dump(doc, f, Dumper=NoAlias, sort_keys=False, width=200)
    print(f"{path}: {len(jobs)} steps on {name}")


os.makedirs(a.outdir, exist_ok=True)
# 1) fetch + distributed ingestion + full analytics (+ smoke test of the benchmark job)
write("wf1_prepare_C3x2.yaml", "C3x2", [
    ("fetch-ingest", {"pysparkJob": {"mainPythonFileUri": f"{CODE}/fetch_ingest.py",
                                     "args": ["--bucket", B, "--out", OUT, "--cluster", "C3x2"]}}),
    ("analytics-full", spark_step("C3x2", ["--users", USERS, "--tag", "C3x2_analytics", "--mode", "analytics",
                                           "--frac-mod", "0"])),
])
# 2) main grid + tuning on the largest trial-safe cluster
tune = []
for r in REPS:
    for lab, props, cache in [("aqeoff-p16", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "16"}, 1),
                              ("aqeoff-p64", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "64"}, 1),
                              ("aqeoff-p200", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"}, 1),
                              ("nocache", {}, 0)]:
        tune.append((f"tune-{lab}-r{r}", spark_step("C3x2", ["--tag", f"C3x2_tune_{lab}_50", "--rep", str(r),
                                                              "--frac-mod", "2", "--frac-keep", "1",
                                                              "--cache", str(cache)], props)))
write("wf2_grid_C3x2.yaml", "C3x2", core_grid("C3x2") + tune)
# 3) 2 workers
write("wf3_grid_C2x2.yaml", "C2x2", core_grid("C2x2"))
# 4) one bigger machine: Spark + DuckDB baselines + parity + DuckDB memory limit
duck = []
for r in REPS:
    for mod, keep, pct in SIZES:
        sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
        duck.append((f"duck-{pct}-r{r}", duck_step("SN4", ["--tag", f"SN4_duck8g_{pct}", "--rep", str(r),
                                                            "--threads", "4", "--mem", "8GB"] + sub)))
for mod, keep, pct in SIZES:
    sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
    duck.append((f"duck4g-{pct}", duck_step("SN4", ["--tag", f"SN4_duck4g_{pct}", "--threads", "4", "--mem", "4GB"] + sub)))
duck.append(("duck-analytics", duck_step("SN4", ["--tag", "SN4_duck_analytics", "--threads", "4", "--mem", "8GB",
                                                  "--analytics"])))
write("wf4_grid_SN4.yaml", "SN4", core_grid("SN4") + duck)
# 4b) DuckDB part alone (first wf4 try: 12 GB limit was OOM-killed on the 16 GB node next to Dataproc's services)
write("wf4b_duck_SN4.yaml", "SN4", duck)
# 5) smallest machine
write("wf5_grid_SN2.yaml", "SN2", core_grid("SN2"))
if a.paid:
    write("wf6_grid_C4x2.yaml", "C4x2", core_grid("C4x2"))
    write("wf7_grid_C2x4.yaml", "C2x4", core_grid("C2x4"))
