"""Generate Dataproc workflow templates (one managed cluster each; steps run strictly one after another,
cluster is deleted automatically at the end, even if a step fails).

usage: python gen_workflows.py --bucket gs://my-bucket --zone europe-west1-b
       [--preuploaded] [--sizes 25,50,100] [--repetitions 1,2,3]
       [--extended] [--disk-gb 50] [--duck-disk-gb 150] [--outdir workflows]

Base cluster set (<= 8 vCPUs; run workflows one at a time):
  SN2   1 node  n2-standard-2  (master runs the executor)   ->  2 executor cores
  SN4   1 node  n2-standard-4                               ->  4 executor cores, 16 GB (DuckDB baseline too)
  C2x2  master n2-standard-2 + 2 workers n2-standard-2      ->  4 executor cores on 2 machines
  C3x2  master n2-standard-2 + 3 workers n2-standard-2      ->  6 executor cores on 3 machines (8 vCPU total)
  --extended adds C4x2 and C2x4. New files are prefixed `new_` by default so
  historical workflow YAML files are not overwritten.
"""
import argparse, os, re, yaml


class NoAlias(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--zone", default="europe-west1-b")
ap.add_argument("--extended", action="store_true", help="include C4x2 and C2x4 workflows")
ap.add_argument("--paid", dest="extended", action="store_true", help=argparse.SUPPRESS)
ap.add_argument("--preuploaded", action="store_true", help="use B/preuploaded/events and B/preuploaded/users")
ap.add_argument("--dataset-prefix", default=None, help="override the dataset prefix in GCS")
ap.add_argument("--dataset-version", default=None)
ap.add_argument("--results-prefix", default="results_new")
ap.add_argument("--campaign", default="campaign2", help="isolated campaign name under results-prefix")
ap.add_argument("--sizes", default="25,50,100", help="comma-separated user percentages")
ap.add_argument("--repetitions", default="1,2,3", help="comma-separated repetition numbers")
ap.add_argument("--run-kind", choices=["cold", "warm"], default="cold")
ap.add_argument("--include-validation", action="store_true",
                help="add the full preuploaded dataset validation step")
ap.add_argument("--strict-reference", action="store_true",
                help="enforce only the verified local 34-file reference counts")
ap.add_argument("--include-analytics", action="store_true",
                help="add full analytics and DuckDB parity output")
ap.add_argument("--include-tuning", action="store_true",
                help="add AQE/partition/cache tuning steps; requires size 50")
ap.add_argument("--smoke-timeout", default="1800s", help="timeout for the independent smoke workflow")
ap.add_argument("--disk-gb", type=int, default=50, help="default balanced boot disk per node")
ap.add_argument("--duck-disk-gb", type=int, default=150, help="balanced boot disk for SN4 DuckDB workflows")
ap.add_argument("--extended-disk-profile", choices=["220", "180"], default="180",
                help="C4x2/C2x4 disk profile; 180 is the default, 220 is available")
ap.add_argument("--c4x2-master-disk-gb", type=int, default=None)
ap.add_argument("--c4x2-worker-disk-gb", type=int, default=None)
ap.add_argument("--c2x4-master-disk-gb", type=int, default=None)
ap.add_argument("--c2x4-worker-disk-gb", type=int, default=None)
ap.add_argument("--dag-timeout", default="86400s", help="Dataproc workflow DAG timeout (600s..86400s)")
ap.add_argument("--prefix", default="new_", help="filename prefix; keep non-empty to protect old YAML")
ap.add_argument("--profile", choices=["pilot", "full"], default="pilot",
                help="separate generated directory to prevent stale pilot/full YAML mixing")
ap.add_argument("--outdir", default=None)
a = ap.parse_args()
a.outdir = a.outdir or os.path.join("workflows", f"campaign2_{a.profile}")
B = a.bucket.rstrip("/")
CODE, OUT = f"{B}/code", f"{B}/{a.results_prefix.strip('/')}/{a.campaign.strip('/')}"
DATASET = a.dataset_prefix.rstrip("/") if a.dataset_prefix else (f"{B}/preuploaded" if a.preuploaded else f"{B}/parquet")
PQ, USERS = f"{DATASET}/events", f"{DATASET}/users"
DATASET_VERSION = a.dataset_version or ("local-events-34-parquet-zstd" if a.preuploaded else "zenodo-events-64-parquet")
SIZE_MAP = {"25": (4, 1, "25"), "50": (2, 1, "50"), "100": (1, 1, "100")}
try:
    SIZES = [SIZE_MAP[x.strip()] for x in a.sizes.split(",") if x.strip()]
    REPS = tuple(int(x.strip()) for x in a.repetitions.split(",") if x.strip())
except KeyError as err:
    ap.error(f"unsupported dataset size: {err.args[0]} (use 25, 50, or 100)")
if not SIZES or not REPS or any(x < 1 for x in REPS):
    ap.error("--sizes and --repetitions must not be empty; repetitions must be positive")
if not a.prefix:
    ap.error("--prefix must be non-empty so historical workflow YAML files cannot be overwritten")
if a.disk_gb <= 0 or a.duck_disk_gb <= 0:
    ap.error("disk sizes must be positive")
if not re.fullmatch(r"\d+s", a.dag_timeout) or not 600 <= int(a.dag_timeout[:-1]) <= 86400:
    ap.error("--dag-timeout must be a protobuf duration from 600s through 86400s")
if not re.fullmatch(r"\d+s", a.smoke_timeout) or not 600 <= int(a.smoke_timeout[:-1]) <= 86400:
    ap.error("--smoke-timeout must be a protobuf duration from 600s through 86400s")

profile = (60, 40, 60, 80) if a.extended_disk_profile == "220" else (60, 30, 60, 60)
C4_MASTER = a.c4x2_master_disk_gb if a.c4x2_master_disk_gb is not None else profile[0]
C4_WORKER = a.c4x2_worker_disk_gb if a.c4x2_worker_disk_gb is not None else profile[1]
C2_MASTER = a.c2x4_master_disk_gb if a.c2x4_master_disk_gb is not None else profile[2]
C2_WORKER = a.c2x4_worker_disk_gb if a.c2x4_worker_disk_gb is not None else profile[3]
if min(C4_MASTER, C4_WORKER, C2_MASTER, C2_WORKER) <= 0:
    ap.error("all extended cluster disk sizes must be positive")

CLUSTERS = {
    # workers, worker type, master type, executor cores, executor memory,
    # executors, memory overhead. C4x2 and C2x4 have 14 GB executor memory
    # total and 1.75 GB/core, leaving YARN/Dataproc headroom.
    "SN2":  (0, None,            "n2-highmem-2",  2, "3g",    1, "768m"),
    "SN4":  (0, None,            "n2-standard-4", 4, "6g",    1, "1024m"),
    "C2x2": (2, "n2-standard-2", "n2-standard-2", 2, "3500m", 2, "768m"),
    "C3x2": (3, "n2-standard-2", "n2-standard-2", 2, "3500m", 3, "768m"),
    "C4x2": (4, "n2-standard-2", "n2-standard-2", 2, "3500m", 4, "768m"),
    "C2x4": (2, "n2-standard-4", "n2-standard-2", 4, "7000m", 2, "1536m"),
}
MACHINE_VCPUS = {"n2-standard-2": 2, "n2-standard-4": 4, "n2-highmem-2": 2}
MACHINE_MEMORY_MB = {"n2-standard-2": 8192, "n2-standard-4": 16384, "n2-highmem-2": 16384}


def memory_mb(value):
    value = str(value).lower()
    if value.endswith("g"):
        return int(float(value[:-1]) * 1024)
    if value.endswith("m"):
        return int(float(value[:-1]))
    return int(value)


def validate_resources(name):
    nw, wtype, mtype, cores, mem, nexe, overhead = CLUSTERS[name]
    executor_container_mb = memory_mb(mem) + memory_mb(overhead)
    worker_type = wtype or mtype
    if cores > MACHINE_VCPUS[worker_type]:
        raise SystemExit(f"{name}: {cores} executor cores exceed {worker_type} capacity")
    if executor_container_mb >= MACHINE_MEMORY_MB[worker_type]:
        raise SystemExit(f"{name}: executor container {executor_container_mb} MB does not fit on {worker_type}")


def cluster_cfg(name, disk_gb=None, master_disk_gb=None, worker_disk_gb=None):
    nw, wtype, mtype, cores, mem, nexe, overhead = CLUSTERS[name]
    master_disk_gb = master_disk_gb or disk_gb or a.disk_gb
    worker_disk_gb = worker_disk_gb or disk_gb or a.disk_gb
    master_disk = {"bootDiskType": "pd-balanced", "bootDiskSizeGb": master_disk_gb}
    worker_disk = {"bootDiskType": "pd-balanced", "bootDiskSizeGb": worker_disk_gb}
    props = {
        "spark:spark.dynamicAllocation.enabled": "false",
        "spark:spark.executor.instances": str(nexe),
        "spark:spark.executor.cores": str(cores),
        "spark:spark.executor.memory": mem,
        "spark:spark.executor.memoryOverhead": overhead,
        "spark:spark.driver.memory": "2g" if not nw else "3g",
        "spark:spark.driver.memoryOverhead": "512m" if not nw else "768m",
        "spark:spark.executor.processTreeMetrics.enabled": "true",
        "spark:spark.sql.session.timeZone": "UTC",
    }
    cfg = {"gceClusterConfig": {"zoneUri": a.zone, "internalIpOnly": False},
           "masterConfig": {"numInstances": 1, "machineTypeUri": mtype, "diskConfig": master_disk},
           "softwareConfig": {"imageVersion": "2.2-debian12", "properties": props}}
    if nw:
        cfg["workerConfig"] = {"numInstances": nw, "machineTypeUri": wtype, "diskConfig": worker_disk}
    else:
        props["dataproc:dataproc.allow.zero.workers"] = "true"
    return {"managedCluster": {"clusterName": f"bda-{name.lower()}", "config": cfg}}


def spark_step(name, args, props=None):
    return {"pysparkJob": {"mainPythonFileUri": f"{CODE}/spark_job.py",
                           "pythonFileUris": [f"{CODE}/listening_spark.py"],
                           "args": ["--input", PQ, "--out", OUT, "--cluster", name,
                                    "--run-kind", a.run_kind, "--campaign", a.campaign,
                                    "--dataset-version", DATASET_VERSION] + args,
                           **({"properties": props} if props else {})}}


def duck_step(name, args):
    return {"pysparkJob": {"mainPythonFileUri": f"{CODE}/duckdb_job.py",
                           "pythonFileUris": [f"{CODE}/listening_duckdb.py"],
                           "args": ["--parquet", PQ, "--users", USERS, "--out", OUT, "--cluster", name,
                                    "--run-kind", a.run_kind, "--campaign", a.campaign,
                                    "--dataset-version", DATASET_VERSION] + args,
                           "properties": {"spark.driver.memory": "512m"}}}  # Spark only launches the script


def core_grid(name, label="spark"):
    steps = []
    for r in REPS:
        for mod, keep, pct in SIZES:
            sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
            steps.append((f"{label}-{pct}-r{r}",
                          spark_step(name, ["--tag", f"{name}_{label}_{pct}", "--rep", str(r)] + sub)))
    return steps


def disk_config_for(name, disk_gb=None):
    if name == "C4x2":
        return C4_MASTER, C4_WORKER
    if name == "C2x4":
        return C2_MASTER, C2_WORKER
    return disk_gb or a.disk_gb, disk_gb or a.disk_gb


def write(fname, name, steps, disk_gb=None, dag_timeout=None):
    jobs, prev = [], None
    for sid, body in steps:
        j = {"stepId": sid, **body}
        if prev:
            j["prerequisiteStepIds"] = [prev]
        jobs.append(j); prev = sid
    master_disk, worker_disk = disk_config_for(name, disk_gb)
    validate_resources(name)
    total_disk = master_disk + CLUSTERS[name][0] * worker_disk
    if total_disk > 250:
        raise SystemExit(f"{name}: {master_disk} GB master + {CLUSTERS[name][0]} x {worker_disk} GB workers = "
                         f"{total_disk} GB exceeds the 250 GB balanced-SSD quota")
    doc = {"dagTimeout": dag_timeout or a.dag_timeout,
           "placement": cluster_cfg(name, master_disk_gb=master_disk, worker_disk_gb=worker_disk),
           "jobs": jobs}
    path = os.path.join(a.outdir, fname)
    with open(path, "w") as f:
        yaml.dump(doc, f, Dumper=NoAlias, sort_keys=False, width=200)
    print(f"{path}: {len(jobs)} steps on {name}")


os.makedirs(a.outdir, exist_ok=True)
P = a.prefix
# Independent smoke workflow: only a 1% core Spark run followed by a 1% core
# DuckDB run. It intentionally has no full validation or full analytics step.
write(f"{P}wf0_smoke_C3x2.yaml", "C3x2", [
    ("spark-smoke", spark_step("C3x2", ["--tag", "C3x2_smoke_spark", "--rep", "1",
                                          "--frac-mod", "100", "--frac-keep", "1"])),
    ("duck-smoke", duck_step("C3x2", ["--tag", "C3x2_smoke_duck", "--rep", "1",
                                        "--threads", "2", "--mem", "4GB",
                                        "--frac-mod", "100", "--frac-keep", "1"])),
], dag_timeout=a.smoke_timeout)

# 1) optional ingestion/validation and optional full analytics. Preuploaded
# mode reads the already imported local parquet directly and never submits the
# Zenodo ingestion step.
prepare = []
if a.preuploaded and a.include_validation:
    validation_args = ["--events", PQ, "--users", USERS, "--out", OUT,
                       "--campaign", a.campaign, "--dataset-version", DATASET_VERSION,
                       "--expected-files", "34"]
    if a.strict_reference:
        validation_args.append("--strict-reference")
    prepare.append(("validate-preuploaded", {"pysparkJob": {
        "mainPythonFileUri": f"{CODE}/validate_dataset.py",
        "pythonFileUris": [f"{CODE}/listening_spark.py"],
        "args": validation_args}}))
elif not a.preuploaded:
    prepare.append(("fetch-ingest", {"pysparkJob": {"mainPythonFileUri": f"{CODE}/fetch_ingest.py",
                                     "args": ["--bucket", B, "--out", OUT, "--cluster", "C3x2",
                                              "--campaign", a.campaign,
                                              "--dataset-version", DATASET_VERSION]}}))
if a.include_analytics:
    prepare.append(("analytics-full", spark_step("C3x2", ["--users", USERS, "--tag", "C3x2_analytics",
                                                             "--mode", "analytics", "--frac-mod", "0"])))
if prepare:
    write(f"{P}wf1_prepare_C3x2.yaml", "C3x2", prepare)
# 2) main grid + tuning on the largest trial-safe cluster
tune = []
if a.include_tuning and any(pct == "50" for _, _, pct in SIZES):
    for r in REPS:
        for lab, props, cache in [("aqeoff-p16", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "16"}, 1),
                                  ("aqeoff-p64", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "64"}, 1),
                                  ("aqeoff-p200", {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200"}, 1),
                                  ("nocache", {}, 0)]:
            tune.append((f"tune-{lab}-r{r}", spark_step("C3x2", ["--tag", f"C3x2_tune_{lab}_50", "--rep", str(r),
                                                                  "--frac-mod", "2", "--frac-keep", "1",
                                                                  "--cache", str(cache)], props)))
write(f"{P}wf2_grid_C3x2.yaml", "C3x2", core_grid("C3x2") + tune)
# 3) 2 workers
write(f"{P}wf3_grid_C2x2.yaml", "C2x2", core_grid("C2x2"))
# 4) one bigger machine: Spark and DuckDB are separate workflows so their
# staging and cache policies cannot contaminate each other.
duck = []
for r in REPS:
    for mod, keep, pct in SIZES:
        sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
        duck.append((f"duck-{pct}-r{r}", duck_step("SN4", ["--tag", f"SN4_duck8g_{pct}", "--rep", str(r),
                                                            "--threads", "4", "--mem", "8GB"] + sub)))
for mod, keep, pct in SIZES:
    sub = [] if mod == 1 else ["--frac-mod", str(mod), "--frac-keep", str(keep)]
    duck.append((f"duck4g-{pct}", duck_step("SN4", ["--tag", f"SN4_duck4g_{pct}", "--threads", "4", "--mem", "4GB"] + sub)))
if a.include_analytics:
    duck.append(("duck-analytics", duck_step("SN4", ["--tag", "SN4_duck_analytics", "--threads", "4", "--mem", "8GB",
                                                      "--analytics"])))
write(f"{P}wf4_grid_SN4_spark.yaml", "SN4", core_grid("SN4"), a.duck_disk_gb)
write(f"{P}wf4b_duck_SN4_balanced{a.duck_disk_gb}.yaml", "SN4", duck, a.duck_disk_gb)
# 5) smallest machine
write(f"{P}wf5_grid_SN2.yaml", "SN2", core_grid("SN2"))
if a.extended:
    write(f"{P}wf6_grid_C4x2.yaml", "C4x2", core_grid("C4x2"))
    write(f"{P}wf7_grid_C2x4.yaml", "C2x4", core_grid("C2x4"))
