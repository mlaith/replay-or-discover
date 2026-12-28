"""Validate the campaign-2 parquet dataset and record failures as JSON."""
import argparse
import json
import os
import time

from pyspark.sql import SparkSession, functions as F, types as T
import listening_spark as L

ap = argparse.ArgumentParser()
ap.add_argument("--events", required=True)
ap.add_argument("--users", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--dataset-version", required=True)
ap.add_argument("--campaign", default="campaign2")
ap.add_argument("--expected-files", type=int, default=None)
ap.add_argument("--strict-reference", action="store_true")
a = ap.parse_args()

spark = SparkSession.builder.appName("validate-preuploaded").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
sc = spark.sparkContext
sc.setLogLevel("WARN")
t0 = time.perf_counter()
rec = {"status": "failed", "campaign": a.campaign, "dataset_version": a.dataset_version,
       "error": None, "strict_reference": a.strict_reference}
try:
    events = spark.read.parquet(a.events)
    users = spark.read.parquet(a.users)
    required_events = {"user_id", "artist_id", "album_id", "track_id", "timestamp"}
    required_users = {"user_id", "country"}
    if set(events.columns) != required_events:
        raise ValueError(f"event schema must be exactly {sorted(required_events)}, got {events.columns}")
    if not required_users.issubset(users.columns):
        raise ValueError(f"user schema missing {sorted(required_users - set(users.columns))}")
    if any(not isinstance(events.schema[column].dataType, T.LongType) for column in required_events):
        raise ValueError(f"event columns must be LongType: {events.schema.simpleString()}")
    if not isinstance(users.schema["user_id"].dataType, T.LongType):
        raise ValueError(f"user_id must be LongType: {users.schema.simpleString()}")
    if not isinstance(users.schema["country"].dataType, T.StringType):
        raise ValueError(f"country must be StringType: {users.schema.simpleString()}")

    clean = events.filter((F.col("timestamp") >= L.TS_MIN) & (F.col("timestamp") < L.TS_MAX))
    null_counts = events.agg(*[F.sum(F.col(c).isNull().cast("long")).alias(c)
                               for c in required_events]).collect()[0].asDict()
    user_null_counts = users.select("user_id", "country").agg(
        F.sum(F.col("user_id").isNull().cast("long")).alias("user_id"),
        F.sum(F.col("country").isNull().cast("long")).alias("country")).collect()[0].asDict()
    duplicate_rows = events.groupBy("user_id", "track_id", "timestamp").count().filter("count > 1") \
        .agg(F.sum(F.col("count") - 1).alias("duplicate_rows")).collect()[0]["duplicate_rows"] or 0
    active_users = clean.select("user_id").distinct()
    user_ids = users.select("user_id").distinct()
    missing_users = active_users.join(user_ids, "user_id", "left_anti").count()
    raw_events = events.count()
    clean_events = clean.count()
    users_rows = users.count()
    users_distinct = users.select("user_id").distinct().count()
    user_duplicate_rows = users_rows - users_distinct
    stats = clean.agg(F.countDistinct("user_id").alias("clean_users"), F.min("timestamp").alias("ts_min"),
                      F.max("timestamp").alias("ts_max")).collect()[0]
    active_count = active_users.count()
    observed = {"raw_events": raw_events, "clean_events": int(clean_events),
                "clean_users": int(stats.clean_users), "warm_plays": None,
                "users_total_rows": users_rows, "users_distinct": users_distinct,
                "user_duplicate_rows": user_duplicate_rows,
                "active_users": active_count, "active_users_missing_from_users": missing_users,
                "active_user_coverage": (0.0 if active_count == 0 else round(1 - missing_users / active_count, 12)),
                "files": events.select(F.input_file_name().alias("file")).distinct().count(),
                "duplicate_rows": int(duplicate_rows), "event_null_counts": null_counts,
                "user_null_counts": user_null_counts, "ts_min": stats.ts_min, "ts_max": stats.ts_max}
    rec.update(observed, event_schema=events.schema.simpleString(), user_schema=users.schema.simpleString())
    if any(int(value or 0) for value in null_counts.values()) or any(int(value or 0) for value in user_null_counts.values()):
        raise ValueError(f"null values found: events={null_counts}, users={user_null_counts}")
    if int(duplicate_rows) or missing_users or user_duplicate_rows:
        raise ValueError(f"duplicate_rows={duplicate_rows}, active users missing from users={missing_users}, "
                         f"duplicate user_id rows={user_duplicate_rows}")
    if a.expected_files is not None and observed["files"] != a.expected_files:
        raise ValueError(f"expected {a.expected_files} event files, got {observed['files']}")

    ev, active = L.prepare(events)
    core, _ = L.core(ev, active)
    monthly = core["monthly"].agg(F.sum("plays").alias("plays"), F.sum("discoveries").alias("discoveries")).collect()[0]
    replay = core["replay"].collect()[0]
    reference = {"events": int(monthly.plays), "warm_plays": int(monthly.plays),
                 "discoveries": int(monthly.discoveries), "eligible": int(replay.eligible),
                 "replayed7": int(replay.replayed7)}
    rec.update(reference)
    if a.strict_reference:
        expected = {"raw_events": 351469333, "clean_events": 351469332, "clean_users": 55143,
                    "users_total_rows": 55190, "users_distinct": 55190, "files": a.expected_files or 34,
                    "duplicate_rows": 0, "events": 331217004, "discoveries": 82977789,
                    "eligible": 82258480, "replayed7": 16826972}
        for key, value in expected.items():
            actual = reference.get(key, observed.get(key))
            if actual != value:
                raise ValueError(f"reference {key} differs: observed={actual} expected={value}")
    rec["status"] = "ok"
except Exception as err:
    rec["error"] = repr(err)[:500]
finally:
    rec["seconds"] = round(time.perf_counter() - t0, 2)
    rec["ts"] = int(time.time())
    text = json.dumps(rec, default=str)
    print(text)
    destination = f"{a.out}/runs/dataset_validation_{rec['ts']}"
    if a.out.startswith("gs://"):
        sc.parallelize([text], 1).saveAsTextFile(destination)
    else:
        os.makedirs(destination, exist_ok=True)
        with open(os.path.join(destination, "part-00000"), "w") as handle:
            handle.write(text + "\n")
    spark.stop()
if rec["status"] != "ok":
    raise SystemExit(1)
