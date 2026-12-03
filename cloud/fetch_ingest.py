"""Step 1 on the cluster: stream the dataset from Zenodo into Cloud Storage, then convert it to Parquet
with Spark (distributed ingestion: Spark splits the 13.86 GB TSV into ~128 MB input splits, the
cluster-scale version of our byte-range chunking). Writes a JSON record to <out>/runs/.

usage: fetch_ingest.py --bucket gs://B --out gs://B/results --cluster C2x3 [--skip-fetch]
"""
import argparse, json, subprocess, time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--bucket", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--cluster", default="?")
ap.add_argument("--files", type=int, default=64)
ap.add_argument("--skip-fetch", action="store_true")
a = ap.parse_args()
Z = "https://zenodo.org/records/3477842/files"
B = a.bucket.rstrip("/")
rec = dict(tag="ingest", cluster=a.cluster)

if not a.skip_fetch:
    t = time.time()
    cmd = (f"set -o pipefail; curl -sSfL '{Z}/events.tar.gz?download=1' | tee >(md5sum > /tmp/events.md5) "
           f"| tar -xzO events.tsv | gsutil -q cp - {B}/raw/events.tsv && "
           f"curl -sSfL '{Z}/users.tsv?download=1' | gsutil -q cp - {B}/raw/users.tsv && "
           f"curl -sSfL '{Z}/README.md?download=1' | gsutil -q cp - {B}/raw/README.md")
    subprocess.run(["bash", "-c", cmd], check=True)
    time.sleep(2)
    rec["fetch_seconds"] = round(time.time() - t, 1)
    rec["targz_md5"] = open("/tmp/events.md5").read().split()[0]
    rec["targz_md5_expected"] = "0a7a8096933c6d58721791c9aae5752f"

spark = SparkSession.builder.appName("ingest").getOrCreate()
sc = spark.sparkContext
schema = T.StructType([T.StructField(c, T.LongType()) for c in
                       ["user_id", "artist_id", "album_id", "track_id", "timestamp"]])
t = time.time()
df = spark.read.csv(f"{B}/raw/events.tsv", sep="\t", header=True, schema=schema, mode="PERMISSIVE")
rec["input_splits"] = df.rdd.getNumPartitions()
df.repartition(a.files).write.mode("overwrite").parquet(f"{B}/parquet/events")
rec["ingest_seconds"] = round(time.time() - t, 1)

p = spark.read.parquet(f"{B}/parquet/events")
s = p.agg(F.count("*").alias("rows"), F.sum(F.col("timestamp").isNull().cast("int")).alias("null_ts"),
          F.sum((F.col("timestamp") < 1104537600).cast("int")).alias("ts_before_2005"),
          F.min("timestamp").alias("ts_min"), F.max("timestamp").alias("ts_max"),
          F.countDistinct("user_id").alias("users")).collect()[0].asDict()
rec.update({k: int(v) for k, v in s.items()})
dups = p.groupBy("user_id", "track_id", "timestamp").count().filter("count > 1") \
        .agg(F.count("*").alias("dup_keys"), F.sum(F.col("count") - 1).alias("dup_rows")).collect()[0]
rec["duplicate_rows"] = int(dups["dup_rows"] or 0)

u = spark.read.csv(f"{B}/raw/users.tsv", sep="\t", header=True)
rec["users_columns"] = u.columns
cc = [c for c in u.columns if "country" in c.lower()][0]
uc = [c for c in u.columns if "user" in c.lower()][0]
u.select(F.col(uc).cast("long").alias("user_id"), F.col(cc).alias("country")) \
 .write.mode("overwrite").parquet(f"{B}/parquet/users")
size = subprocess.run(["bash", "-c", f"gsutil du -s {B}/parquet/events | cut -d' ' -f1; "
                                      f"gsutil du -s {B}/raw/events.tsv | cut -d' ' -f1"],
                      capture_output=True, text=True).stdout.split()
rec["parquet_bytes"], rec["tsv_bytes"] = int(size[0]), int(size[1])
rec["ts"] = int(time.time())
print(json.dumps(rec))
sc.parallelize([json.dumps(rec)], 1).saveAsTextFile(f"{a.out}/runs/ingest_{rec['ts']}")
spark.stop()
