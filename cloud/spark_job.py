"""One Spark benchmark run with a common core boundary and failure record."""
import argparse
import hashlib
import json
import math
import numbers
import os
import shutil
import threading
import time
import urllib.request

from pyspark.sql import SparkSession, functions as F
import listening_spark as L

ap = argparse.ArgumentParser()
ap.add_argument("--input", required=True); ap.add_argument("--users", default=None)
ap.add_argument("--out", required=True); ap.add_argument("--tag", required=True)
ap.add_argument("--rep", type=int, default=1); ap.add_argument("--cluster", default="local")
ap.add_argument("--frac-mod", type=int, default=0); ap.add_argument("--frac-keep", type=int, default=0)
ap.add_argument("--mode", default="core", choices=["core", "analytics"])
ap.add_argument("--cache", type=int, default=1); ap.add_argument("--warmup", type=int, default=30)
ap.add_argument("--run-kind", choices=["cold", "warm"], default="cold")
ap.add_argument("--campaign", default="campaign2"); ap.add_argument("--dataset-version", default="unspecified")
a = ap.parse_args()


def rate(n, seconds):
    return round(n / seconds) if seconds and n is not None else None


def failure_kind(message):
    lower = message.lower()
    if "timeout" in lower:
        return "timeout"
    if "memory" in lower or "oom" in lower:
        return "out_of_memory"
    if "disk" in lower or "space" in lower:
        return "disk_full"
    return "unknown"


def fingerprint(frames, quantiles):
    def normalize(value):
        if value is None:
            return None
        if hasattr(value, "item"):
            value = value.item()
        if isinstance(value, float):
            if math.isnan(value):
                return None
            return int(value) if value.is_integer() else round(value, 12)
        if isinstance(value, numbers.Integral):
            return int(value)
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return value
    payload = {}
    for name in ("monthly", "replay", "groups"):
        frame = frames[name]
        rows = [[normalize(value) for value in row] for row in frame.itertuples(index=False, name=None)]
        payload[name] = {"columns": list(frame.columns), "rows": sorted(rows, key=lambda row: json.dumps(row))}
    payload["quantiles"] = [int(x) for x in quantiles]
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def effective_conf(sc, spark, key, default):
    try:
        value = sc.getConf().get(key, None)
        return value if value is not None else spark.conf.get(key)
    except Exception:
        return default


def executor_metrics(sc):
    try:
        base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
        exs = json.load(urllib.request.urlopen(f"{base}/allexecutors", timeout=20))
        workers = [x for x in exs if x["id"] != "driver"]
        pk = lambda x, k: (x.get("peakMemoryMetrics") or {}).get(k, 0)
        out = dict(n_executors=len(workers),
                   max_exec_jvm_heap_mb=round(max([pk(x, "JVMHeapMemory") for x in workers] or [0]) / 2**20),
                   max_exec_rss_mb=round(max([pk(x, "ProcessTreeJVMRSSMemory") for x in workers] or [0]) / 2**20),
                   sum_exec_rss_mb=round(sum(pk(x, "ProcessTreeJVMRSSMemory") for x in workers) / 2**20),
                   shuffle_read_mb=round(sum(x.get("totalShuffleRead", 0) for x in workers) / 2**20),
                   shuffle_write_mb=round(sum(x.get("totalShuffleWrite", 0) for x in workers) / 2**20),
                   gc_time_s=round(sum(x.get("totalGCTime", 0) for x in workers) / 1000, 1),
                   task_time_s=round(sum(x.get("totalDuration", 0) for x in workers) / 1000, 1))
        stages = json.load(urllib.request.urlopen(f"{base}/stages?status=complete", timeout=20))
        out["stages"] = len(stages)
        out["spill_disk_mb"] = round(sum(s.get("diskBytesSpilled", 0) for s in stages) / 2**20)
        return out
    except Exception as err:
        return {"metrics_error": repr(err)[:200]}


def save_record(spark, sc, rec):
    text = json.dumps(rec)
    print(text)
    destination = f"{a.out}/runs/{a.tag}_r{a.rep}_{rec['ts']}"
    if a.out.startswith("gs://"):
        sc.parallelize([text], 1).saveAsTextFile(destination)
    else:
        os.makedirs(destination, exist_ok=True)
        with open(os.path.join(destination, "part-00000"), "w") as handle:
            handle.write(text + "\n")


spark = SparkSession.builder.appName(f"{a.tag}-r{a.rep}").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
sc = spark.sparkContext; sc.setLogLevel("WARN")
disk_path = "/tmp"; disk_stop = [False]
disk_free_start = shutil.disk_usage(disk_path).free; disk_free_min = [disk_free_start]


def monitor_disk():
    while not disk_stop[0]:
        try:
            disk_free_min[0] = min(disk_free_min[0], shutil.disk_usage(disk_path).free)
        except OSError:
            pass
        time.sleep(0.2)


monitor = threading.Thread(target=monitor_disk, daemon=True); monitor.start()
e2e_start = time.perf_counter()
rec = dict(tag=a.tag, rep=a.rep, cluster=a.cluster, engine="spark", mode=a.mode, cache=a.cache,
           run_kind=a.run_kind, campaign=a.campaign, dataset_version=a.dataset_version, warmup=a.warmup,
           pct=round(100 * a.frac_keep / a.frac_mod, 1) if a.frac_mod else 100.0,
           status="failed", error=None, failure_kind=None, events=None, users=None, seconds=None,
           extra_seconds=None, end_to_end_seconds=None, core_end_to_end_seconds=None,
           full_end_to_end_seconds=None, data_staging_seconds=0.0, workload_seconds=None,
           staging_policy="direct_gcs_read_no_local_staging",
           cache_policy="spark_dataframe_cache_enabled" if a.cache else "disabled",
           cache_effects_controlled=False)
try:
    t_workload = time.perf_counter()
    ev = L.subset(spark.read.parquet(a.input), a.frac_mod or None, a.frac_keep)
    e, users = L.prepare(ev)
    if a.cache:
        users = users.cache(); e = e.cache()
    res, q = L.core(e, users, a.warmup)
    out = {k: v.toPandas() for k, v in res.items()}
    tot = users.agg(F.sum("u_events").alias("events"), F.count("*").alias("users")).collect()[0]
    workload_seconds = time.perf_counter() - t_workload
    core_end_to_end_seconds = time.perf_counter() - e2e_start
    r = out["replay"].iloc[0]
    rec.update(events=int(tot["events"]), users=int(tot["users"]), seconds=round(workload_seconds, 2),
               workload_seconds=round(workload_seconds, 2), core_end_to_end_seconds=round(core_end_to_end_seconds, 2),
               discoveries=int(out["monthly"].discoveries.sum()), warm_plays=int(out["monthly"].plays.sum()),
               eligible=int(r.eligible), replayed7=int(r.replayed7), activity_quantiles=[int(x) for x in q],
               quantile_method="exact_nearest_rank", materialized_results=["monthly", "replay", "groups"],
               core_result_fingerprint=fingerprint(out, q), status="ok")
    if a.mode == "analytics":
        country = spark.read.parquet(a.users).select("user_id", "country") if a.users else None
        x = L.extras(e, users, country, a.warmup)
        extra_start = time.perf_counter()
        xo = {k: v.toPandas() for k, v in x.items() if k != "per_user"}; per_user = x["per_user"].toPandas()
        rec["extra_seconds"] = round(time.perf_counter() - extra_start, 2)
        for key, value in {**out, **xo, "per_user": per_user}.items():
            spark.createDataFrame(value).coalesce(1).write.mode("overwrite").option("header", True).csv(
                f"{a.out}/analytics/{a.tag}/{key}")
        import pandas as pd
        qdf = pd.DataFrame({"q": [0.25, 0.5, 0.75], "u_events": q})
        spark.createDataFrame(qdf).coalesce(1).write.mode("overwrite").option("header", True).csv(
            f"{a.out}/analytics/{a.tag}/group_quantiles")
        rec["materialized_results"] += ["delay", "active", "artist", "per_user", "group_quantiles"]
    rec["full_end_to_end_seconds"] = round(time.perf_counter() - e2e_start, 2)
    rec["end_to_end_seconds"] = rec["full_end_to_end_seconds"]
except Exception as err:
    message = repr(err)[:500]
    rec.update(status="failed", error=message, failure_kind=failure_kind(message),
               full_end_to_end_seconds=round(time.perf_counter() - e2e_start, 2))
finally:
    disk_stop[0] = True; monitor.join(timeout=1)
    rec.update(disk_path=disk_path, disk_free_mb_start=round(disk_free_start / 2**20),
               disk_free_mb_min=round(disk_free_min[0] / 2**20),
               disk_free_mb_end=round(shutil.disk_usage(disk_path).free / 2**20))
    rec["events_per_workload_s"] = rate(rec.get("events"), rec.get("workload_seconds"))
    rec["events_per_s"] = rec["events_per_workload_s"]
    rec["events_per_core_end_to_end_s"] = rate(rec.get("events"), rec.get("core_end_to_end_seconds"))
    rec["events_per_end_to_end_s"] = rate(rec.get("events"), rec.get("full_end_to_end_seconds"))
    rec["events_per_data_staging_s"] = None; rec["data_staging_mb_per_s"] = None
    rec["conf"] = {key: effective_conf(sc, spark, key, default) for key, default in (
        ("spark.sql.shuffle.partitions", "200"), ("spark.sql.adaptive.enabled", "true"),
        ("spark.executor.instances", None), ("spark.executor.cores", None),
        ("spark.executor.memory", None), ("spark.executor.memoryOverhead", None),
        ("spark.driver.memory", None), ("spark.driver.memoryOverhead", None),
        ("spark.dynamicAllocation.enabled", "false"))}
    rec["spark_version"] = spark.version; rec.update(executor_metrics(sc)); rec["ts"] = int(time.time())
    rec["run_id"] = f"{a.campaign}:{a.dataset_version}:{a.tag}:r{a.rep}:{rec['ts']}"
    try:
        save_record(spark, sc, rec)
    finally:
        spark.stop()
if rec["status"] != "ok":
    raise SystemExit(1)
