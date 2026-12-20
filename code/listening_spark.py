"""Replay or Discover? -- listening metrics in PySpark.

Definitions
-----------
* discovery     : a listener's first recorded play of a track  (rn == 1 over (user, track) by time)
* repetition    : any later play of an already-discovered (user, track) pair
* 7-day replay  : the discovered track is played again within 7 days (604,800 s) of the discovery
* warm-up       : events whose UTC calendar date is < W days after the user's first recorded date are
                  excluded from rates (left-censoring: at the start of a log everything looks new). W=30 default.
* follow-up     : a discovery is eligible for the replay rate only if the user's last recorded event is
                  >= 7 days later (right-censoring).
Variants: replay excluding re-plays within 30 min (same session / re-scrobble); replay restricted to
discoveries after which the user was active (>=1 play) on at least one of the next 7 calendar days.

One shuffle on (user_id, track_id) serves both de-duplication and the window function.
"""
import math

from pyspark.sql import SparkSession, functions as F, Window

DAY = 86400
WEEK = 7 * DAY
TS_MIN, TS_MAX = 1104537600, 1420070400   # 2005-01-01 .. 2015-01-01 (drops the 1970 outlier)
WARMUPS = (0, 30, 90, 180)


def build_local_spark(threads=2, shuffle_partitions=16, driver_mem="5g", app="bda", aqe=True):
    return (SparkSession.builder.appName(app).master(f"local[{threads}]")
            .config("spark.driver.memory", driver_mem)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .config("spark.sql.adaptive.enabled", str(aqe).lower())
            .getOrCreate())


def subset(ev, frac_mod=None, frac_keep=None):
    """Keep complete histories of a user subset: user_id % frac_mod < frac_keep."""
    if frac_mod:
        ev = ev.filter((F.col("user_id") % frac_mod) < frac_keep)
    return ev


def prepare(ev):
    """Clean + enrich. Returns per-event frame with rn, next_ts, dsf (days since user's first date)."""
    ev = (ev.select("user_id", "artist_id", "track_id", "timestamp")
            .filter((F.col("timestamp") >= TS_MIN) & (F.col("timestamp") < TS_MAX))
            .repartition("user_id", "track_id")
            .dropDuplicates(["user_id", "track_id", "timestamp"])
            .withColumn("date", F.to_date(F.timestamp_seconds("timestamp"))))
    users = (ev.groupBy("user_id")
               .agg(F.min("timestamp").alias("u_first"), F.max("timestamp").alias("u_last"),
                    F.count("*").alias("u_events"))
               .withColumn("u_first_date", F.to_date(F.timestamp_seconds("u_first"))))
    w = Window.partitionBy("user_id", "track_id").orderBy("timestamp")
    ev = (ev.withColumn("rn", F.row_number().over(w))
            .withColumn("next_ts", F.lead("timestamp").over(w))
            .join(F.broadcast(users), "user_id")
            .withColumn("dsf", F.datediff("date", "u_first_date"))
            .withColumn("is_disc", (F.col("rn") == 1).cast("int")))
    return ev, users


def discoveries(ev, warmup=30):
    gap = F.col("next_ts") - F.col("timestamp")
    return (ev.filter((F.col("is_disc") == 1) & (F.col("dsf") >= warmup))
              .withColumn("followup_ok", F.col("u_last") >= F.col("timestamp") + WEEK)
              .withColumn("gap", gap)
              .withColumn("replay7", F.coalesce(gap <= WEEK, F.lit(False)).cast("int"))
              .withColumn("replay7_30m", F.coalesce((gap <= WEEK) & (gap > 1800), F.lit(False)).cast("int")))


def activity_quantiles(users):
    """Return exact nearest-rank quartiles, shared semantically with DuckDB.

    The user table is small (one row per user), so collecting only this one
    integer column avoids the approximation used by the historical benchmark.
    The explicit nearest-rank definition makes the group boundaries
    reproducible across engines.
    """
    values = [int(r[0]) for r in users.select("u_events").orderBy("u_events").collect()]
    if not values:
        return [0, 0, 0]
    n = len(values)
    return [values[max(0, min(n - 1, math.ceil(p * n) - 1))]
            for p in (0.25, 0.5, 0.75)]


def core(ev, users, warmup=30):
    """The benchmarked workload: monthly rates, replay summary, activity-group rates."""
    warm = ev.filter(F.col("dsf") >= warmup)
    monthly = (warm.groupBy(F.date_format("date", "yyyy-MM").alias("month"))
                   .agg(F.count("*").alias("plays"), F.sum("is_disc").alias("discoveries"),
                        F.countDistinct("user_id").alias("users"))
                   .orderBy("month"))
    elig = discoveries(ev, warmup).filter("followup_ok")
    replay = elig.agg(F.count("*").alias("eligible"), F.coalesce(F.sum("replay7"), F.lit(0)).alias("replayed7"),
                      F.coalesce(F.sum("replay7_30m"), F.lit(0)).alias("replayed7_30m"))
    q = activity_quantiles(users)
    grp = (F.when(F.col("u_events") <= q[0], "Q1").when(F.col("u_events") <= q[1], "Q2")
            .when(F.col("u_events") <= q[2], "Q3").otherwise("Q4"))
    g_plays = warm.groupBy(grp.alias("activity_group")).agg(F.count("*").alias("plays"), F.sum("is_disc").alias("discoveries"),
                                                   F.countDistinct("user_id").alias("users"))
    g_rep = elig.groupBy(grp.alias("activity_group")).agg(F.count("*").alias("eligible"), F.sum("replay7").alias("replayed7"))
    groups = g_plays.join(g_rep, "activity_group", "left").orderBy("activity_group")
    return dict(monthly=monthly, replay=replay, groups=groups), q


def extras(ev, users, country=None, warmup=30):
    """Analysis-only outputs (not part of the benchmark)."""
    out = {}
    disc = discoveries(ev, warmup)
    elig = disc.filter("followup_ok")
    # time until second play
    h = F.col("gap") / 3600.0
    bucket = (F.when(F.col("gap").isNull(), "never").when(h <= 0.5, "<=30m").when(h <= 24, "30m-1d")
               .when(h <= 168, "1-7d").when(h <= 720, "7-30d").otherwise(">30d"))
    out["delay"] = elig.groupBy(bucket.alias("bucket")).count()
    # activity during follow-up (gap sensitivity)
    days = ev.select("user_id", "date").distinct()
    probe = (elig.select("user_id", "track_id", "date")
                 .withColumn("d2", F.explode(F.sequence(F.date_add("date", 1), F.date_add("date", 7)))))
    active = (probe.join(days.withColumnRenamed("date", "d2"), ["user_id", "d2"])
                   .select("user_id", "track_id").distinct().withColumn("active7", F.lit(1)))
    ea = elig.join(active, ["user_id", "track_id"], "left").fillna(0, ["active7"])
    out["active"] = ea.groupBy("active7").agg(F.count("*").alias("eligible"), F.sum("replay7").alias("replayed7"))
    # new artist vs known artist
    af = ev.groupBy("user_id", "artist_id").agg(F.min("timestamp").alias("a_first"))
    da = disc.join(af, ["user_id", "artist_id"]).withColumn("new_artist", (F.col("timestamp") == F.col("a_first")).cast("int"))
    out["artist"] = da.groupBy("new_artist").agg(
        F.count("*").alias("discoveries"),
        F.sum(F.when(F.col("followup_ok"), 1).otherwise(0)).alias("eligible"),
        F.sum(F.when(F.col("followup_ok"), F.col("replay7")).otherwise(0)).alias("replayed7"))
    # warm-up sensitivity (one pass)
    aggs = []
    for W in WARMUPS:
        c = F.col("dsf") >= W
        de = c & (F.col("is_disc") == 1) & (F.col("u_last") >= F.col("timestamp") + WEEK)
        aggs += [F.sum(F.when(c, 1).otherwise(0)).alias(f"plays_w{W}"),
                 F.sum(F.when(c & (F.col("is_disc") == 1), 1).otherwise(0)).alias(f"disc_w{W}"),
                 F.sum(F.when(de, 1).otherwise(0)).alias(f"elig_w{W}"),
                 F.sum(F.when(de & F.coalesce(F.col("next_ts") - F.col("timestamp") <= WEEK, F.lit(False)), 1)
                        .otherwise(0)).alias(f"rep_w{W}")]
    out["warmup"] = ev.agg(*aggs)
    # activity gaps
    wd = Window.partitionBy("user_id").orderBy("date")
    out["gaps"] = (days.withColumn("g", F.datediff("date", F.lag("date").over(wd)))
                       .groupBy("user_id").agg(F.max("g").alias("max_gap_days"),
                                               F.count("*").alias("active_days")))
    # per user (for distributions + country)
    warm = ev.filter(F.col("dsf") >= warmup)
    pu = (warm.groupBy("user_id").agg(F.count("*").alias("plays"), F.sum("is_disc").alias("discoveries"))
              .join(elig.groupBy("user_id").agg(F.count("*").alias("eligible"), F.sum("replay7").alias("replayed7")),
                    "user_id", "left").fillna(0, ["eligible", "replayed7"])
              .join(users.select("user_id", "u_events", "u_first", "u_last"), "user_id"))
    if country is not None:
        pu = pu.join(F.broadcast(country), "user_id", "left")
    out["per_user"] = pu
    return out
