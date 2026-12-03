"""One Spark run (benchmark or full analytics). Works on Dataproc (spark-submit) and locally.

Writes one JSON record per run to <out>/runs/ with runtime, events, Spark conf and executor metrics
(peak JVM heap / process RSS, shuffle read/write) taken from Spark's REST API before the app stops.
mode=core      : the benchmarked workload (prepare + monthly + replay + activity groups)
mode=analytics : core + all extra analyses, results written as CSV to <out>/analytics/<tag>/
"""
import argparse, json, time, urllib.request, sys
from pyspark.sql import SparkSession, functions as F
import listening_spark as L

ap = argparse.ArgumentParser()
ap.add_argument("--input", required=True)
ap.add_argument("--users", default=None)
ap.add_argument("--out", required=True)
ap.add_argument("--tag", required=True)
ap.add_argument("--rep", type=int, default=1)
ap.add_argument("--cluster", default="local")
ap.add_argument("--frac-mod", type=int, default=0)
ap.add_argument("--frac-keep", type=int, default=0)
ap.add_argument("--mode", default="core", choices=["core", "analytics"])
ap.add_argument("--cache", type=int, default=1)
ap.add_argument("--warmup", type=int, default=30)
a = ap.parse_args()

spark = SparkSession.builder.appName(f"{a.tag}-r{a.rep}").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
sc = spark.sparkContext
sc.setLogLevel("WARN")


def save_csv(pdf, name):
    spark.createDataFrame(pdf).coalesce(1).write.mode("overwrite").option("header", True) \
         .csv(f"{a.out}/analytics/{a.tag}/{name}")


t0 = time.time()
ev = L.subset(spark.read.parquet(a.input), a.frac_mod or None, a.frac_keep)
e, users = L.prepare(ev)
users = users.cache()
if a.cache:
    e = e.cache()
res, q = L.core(e, users, a.warmup)
out = {k: v.toPandas() for k, v in res.items()}
tot = users.agg(F.sum("u_events").alias("events"), F.count("*").alias("users")).collect()[0]
t_core = time.time() - t0

t_extra = None
if a.mode == "analytics":
    country = None
    if a.users:
        country = spark.read.parquet(a.users).select("user_id", "country")
    x = L.extras(e, users, country, a.warmup)
    t1 = time.time()
    xo = {k: v.toPandas() for k, v in x.items() if k != "per_user"}
    pu = x["per_user"].toPandas()
    t_extra = time.time() - t1
    for k, v in {**out, **xo}.items():
        save_csv(v, k)
    save_csv(pu, "per_user")
    import pandas as pd
    save_csv(pd.DataFrame({"q": [0.25, 0.5, 0.75], "u_events": q}), "group_quantiles")

# executor metrics from the Spark REST API (driver-local)
ex = {}
try:
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    exs = json.load(urllib.request.urlopen(f"{base}/allexecutors", timeout=20))
    workers = [x for x in exs if x["id"] != "driver"]
    pk = lambda x, k: (x.get("peakMemoryMetrics") or {}).get(k, 0)
    ex = dict(n_executors=len(workers),
              max_exec_jvm_heap_mb=round(max([pk(x, "JVMHeapMemory") for x in workers] or [0]) / 2**20),
              max_exec_rss_mb=round(max([pk(x, "ProcessTreeJVMRSSMemory") for x in workers] or [0]) / 2**20),
              sum_exec_rss_mb=round(sum(pk(x, "ProcessTreeJVMRSSMemory") for x in workers) / 2**20),
              driver_jvm_heap_mb=round(sum(pk(x, "JVMHeapMemory") for x in exs if x["id"] == "driver") / 2**20),
              shuffle_read_mb=round(sum(x.get("totalShuffleRead", 0) for x in workers) / 2**20),
              shuffle_write_mb=round(sum(x.get("totalShuffleWrite", 0) for x in workers) / 2**20),
              gc_time_s=round(sum(x.get("totalGCTime", 0) for x in workers) / 1000, 1),
              task_time_s=round(sum(x.get("totalDuration", 0) for x in workers) / 1000, 1))
    st = json.load(urllib.request.urlopen(f"{base}/stages?status=complete", timeout=20))
    ex["stages"] = len(st)
    ex["spill_disk_mb"] = round(sum(s.get("diskBytesSpilled", 0) for s in st) / 2**20)
except Exception as err:  # metrics are best-effort
    ex["metrics_error"] = repr(err)[:200]

conf = {k: v for k, v in sc.getConf().getAll() if k in (
    "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled", "spark.executor.instances",
    "spark.executor.cores", "spark.executor.memory", "spark.driver.memory", "spark.dynamicAllocation.enabled")}
r = out["replay"].iloc[0]
rec = dict(tag=a.tag, rep=a.rep, cluster=a.cluster, mode=a.mode, cache=a.cache,
           pct=round(100 * a.frac_keep / a.frac_mod, 1) if a.frac_mod else 100.0,
           events=int(tot["events"]), users=int(tot["users"]),
           seconds=round(t_core, 2), extra_seconds=round(t_extra, 2) if t_extra else None,
           events_per_s=round(int(tot["events"]) / t_core),
           discoveries=int(out["monthly"].discoveries.sum()), warm_plays=int(out["monthly"].plays.sum()),
           eligible=int(r.eligible), replayed7=int(r.replayed7),
           conf=conf, spark_version=spark.version, ts=int(time.time()), **ex)
print(json.dumps(rec))
sc.parallelize([json.dumps(rec)], 1).saveAsTextFile(f"{a.out}/runs/{a.tag}_r{a.rep}_{rec['ts']}")
spark.stop()
