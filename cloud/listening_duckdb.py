"""Replay or Discover? -- the same metrics in DuckDB SQL (single-node baseline + cross-check).
Definitions identical to listening_spark.py."""
import duckdb

DAY = 86400
WEEK = 7 * DAY
TS_MIN, TS_MAX = 1104537600, 1420070400


def connect(threads=1, mem="4GB", temp_dir=None):
    con = duckdb.connect()
    con.execute(f"SET threads={threads}; SET memory_limit='{mem}'; SET TimeZone='UTC'; SET preserve_insertion_order=false;")
    if temp_dir:
        con.execute(f"SET temp_directory='{temp_dir}'")
    return con


def prepare(con, source, frac_mod=None, frac_keep=None):
    """source: a SQL relation, e.g. "read_parquet('data/*.parquet')"."""
    where = f"AND user_id % {frac_mod} < {frac_keep}" if frac_mod else ""
    con.execute(f"""
    CREATE OR REPLACE TEMP TABLE ev0 AS
      SELECT DISTINCT ON (user_id, track_id, timestamp) user_id, artist_id, track_id, timestamp,
             CAST(to_timestamp(timestamp) AS DATE) AS date
      FROM {source} WHERE timestamp >= {TS_MIN} AND timestamp < {TS_MAX} {where};
    CREATE OR REPLACE TEMP TABLE users AS
      SELECT user_id, min(timestamp) u_first, max(timestamp) u_last, count(*) u_events,
             CAST(to_timestamp(min(timestamp)) AS DATE) u_first_date
      FROM ev0 GROUP BY user_id;
    CREATE OR REPLACE TEMP TABLE ev AS
      SELECT e.*, u.u_last, u.u_events, (e.date - u.u_first_date) AS dsf,
             row_number() OVER w AS rn, lead(e.timestamp) OVER w AS next_ts
      FROM ev0 e JOIN users u USING (user_id)
      WINDOW w AS (PARTITION BY e.user_id, e.track_id ORDER BY e.timestamp);
    DROP TABLE ev0;
    """)


def core(con, warmup=30):
    monthly = con.execute(f"""
      SELECT strftime(date, '%Y-%m') AS month, count(*) AS plays, sum((rn=1)::BIGINT) AS discoveries,
             count(DISTINCT user_id) AS users
      FROM ev WHERE dsf >= {warmup} GROUP BY 1 ORDER BY 1""").df()
    replay = con.execute(f"""
      SELECT count(*) AS eligible,
             sum(CASE WHEN next_ts - timestamp <= {WEEK} THEN 1 ELSE 0 END) AS replayed7,
             sum(CASE WHEN next_ts - timestamp <= {WEEK} AND next_ts - timestamp > 1800 THEN 1 ELSE 0 END) AS replayed7_30m
      FROM ev WHERE rn = 1 AND dsf >= {warmup} AND u_last >= timestamp + {WEEK}""").df()
    return dict(monthly=monthly, replay=replay)


def extras(con, warmup=30, country_source=None):
    out = {}
    con.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS
      SELECT user_id, track_id, artist_id, timestamp, date, next_ts - timestamp AS gap,
             (CASE WHEN next_ts - timestamp <= {WEEK} THEN 1 ELSE 0 END) AS replay7
      FROM ev WHERE rn = 1 AND dsf >= {warmup} AND u_last >= timestamp + {WEEK}""")
    out["delay"] = con.execute("""
      SELECT CASE WHEN gap IS NULL THEN 'never' WHEN gap <= 1800 THEN '<=30m' WHEN gap <= 86400 THEN '30m-1d'
                  WHEN gap <= 604800 THEN '1-7d' WHEN gap <= 2592000 THEN '7-30d' ELSE '>30d' END AS bucket,
             count(*) AS count FROM elig GROUP BY 1""").df()
    out["active"] = con.execute("""
      WITH days AS (SELECT DISTINCT user_id, date FROM ev),
      act AS (SELECT DISTINCT e.user_id, e.track_id FROM elig e JOIN days d
              ON d.user_id = e.user_id AND d.date > e.date AND d.date <= e.date + 7)
      SELECT (a.user_id IS NOT NULL)::INT AS active7, count(*) AS eligible, sum(replay7) AS replayed7
      FROM elig e LEFT JOIN act a USING (user_id, track_id) GROUP BY 1""").df()
    out["artist"] = con.execute(f"""
      WITH af AS (SELECT user_id, artist_id, min(timestamp) a_first FROM ev GROUP BY 1, 2)
      SELECT (e.timestamp = af.a_first)::INT AS new_artist, count(*) AS discoveries,
             sum((u_last >= e.timestamp + {WEEK})::INT) AS eligible,
             sum(CASE WHEN u_last >= e.timestamp + {WEEK} AND next_ts - e.timestamp <= {WEEK} THEN 1 ELSE 0 END) AS replayed7
      FROM ev e JOIN af USING (user_id, artist_id) WHERE rn = 1 AND dsf >= {warmup} GROUP BY 1""").df()
    if country_source:
        out["country"] = con.execute(f"""
          WITH pu AS (SELECT user_id, count(*) plays, sum((rn=1)::BIGINT) disc FROM ev WHERE dsf >= {warmup} GROUP BY 1),
               pr AS (SELECT user_id, count(*) elig, sum(replay7) rep FROM elig GROUP BY 1)
          SELECT c.country, count(*) AS users, sum(plays) AS plays, sum(disc) AS discoveries,
                 sum(coalesce(elig, 0)) AS eligible, sum(coalesce(rep, 0)) AS replayed7
          FROM pu LEFT JOIN pr USING (user_id) JOIN {country_source} c USING (user_id)
          GROUP BY 1 ORDER BY users DESC""").df()
    return out
