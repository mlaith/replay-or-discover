"""Hand-checked toy log. Run:  python -m pytest -q code/test_metrics.py

User 1 (first play 2010-01-01 = day 0; warm-up covers days 0-29):
  #  day  time   track(artist)  meaning
  1  0    10:00  10 (100)       discovery in warm-up (excluded)
  2  0    10:05  10 (100)       repeat in warm-up (excluded)
  3  40   12:00  11 (100)       DISCOVERY, eligible, replayed after 1d21h -> replay7=1, >30m
  4  40   12:10  12 (101)       DISCOVERY, eligible, next play day 60 -> replay7=0   (new artist)
  5  42   09:00  11 (100)       repeat           (+ an exact duplicate row, must be removed)
  6  45   09:00  10 (100)       repeat
  7  50   08:00  13 (100)       DISCOVERY, eligible, replayed after 10 min -> replay7=1, 30m-variant=0
  8  50   08:10  13 (100)       repeat
  9  60   10:00  12 (101)       repeat
 10  70   10:00  14 (102)       DISCOVERY, NOT eligible (last event day 72 < day 77)  (new artist)
 11  72   10:00  10 (100)       repeat (user's last event)
User 2 (first play 2010-01-06):
  a  0    10:00  20 (200)       discovery in warm-up
  b  35   10:00  20 (200)       repeat
  c  35   11:00  21 (200)       DISCOVERY, eligible (last event day 50), never replayed
  d  50   10:00  22 (201)       DISCOVERY, not eligible                       (new artist)

Expected (warm-up 30): plays 12, discoveries 6 -> rate 0.5; Feb: 9 plays / 5 disc (user1: 3, user2: 2), Mar: 3 / 1.
Eligible 4 (ev3, ev4, ev7, c): replay7 = 2/4, 30-min variant = 1/4.
Active in the next 7 days: ev3, ev4 yes; ev7, c no -> replay among active = 1/2.
New-artist discoveries: ev4, ev10, d = 3 of 6.  Delay buckets: 1-7d, 7-30d, <=30m, never.
Warm-up 0: plays 15, discoveries 8.
"""
import sys, os
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(__file__))
D, T0 = 86400, 1262304000  # 2010-01-01 00:00 UTC


def t(day, hh, mm=0, base=T0):
    return base + day * D + hh * 3600 + mm * 60


U2 = T0 + 5 * D
ROWS = [  # user, artist, album, track, timestamp
    (1, 100, 1, 10, t(0, 10)), (1, 100, 1, 10, t(0, 10, 5)), (1, 100, 1, 11, t(40, 12)),
    (1, 101, 2, 12, t(40, 12, 10)), (1, 100, 1, 11, t(42, 9)), (1, 100, 1, 11, t(42, 9)),
    (1, 100, 1, 10, t(45, 9)), (1, 100, 1, 13, t(50, 8)), (1, 100, 1, 13, t(50, 8, 10)),
    (1, 101, 2, 12, t(60, 10)), (1, 102, 3, 14, t(70, 10)), (1, 100, 1, 10, t(72, 10)),
    (2, 200, 4, 20, t(0, 10, base=U2)), (2, 200, 4, 20, t(35, 10, base=U2)),
    (2, 200, 4, 21, t(35, 11, base=U2)), (2, 201, 5, 22, t(50, 10, base=U2)),
    (3, 300, 6, 30, 36),  # the 1970 outlier: must be dropped entirely
]
COLS = ["user_id", "artist_id", "album_id", "track_id", "timestamp"]
COUNTRY = pd.DataFrame({"user_id": [1, 2], "country": ["TR", "DE"]})


def check(monthly, replay, delay, active, artist):
    m = monthly.set_index("month")
    assert int(m.plays.sum()) == 12 and int(m.discoveries.sum()) == 6
    assert (int(m.loc["2010-02", "plays"]), int(m.loc["2010-02", "discoveries"])) == (9, 5)
    assert (int(m.loc["2010-03", "plays"]), int(m.loc["2010-03", "discoveries"])) == (3, 1)
    r = replay.iloc[0]
    assert (int(r.eligible), int(r.replayed7), int(r.replayed7_30m)) == (4, 2, 1)
    d = delay.set_index("bucket")["count"].to_dict()
    assert d == {"1-7d": 1, "7-30d": 1, "<=30m": 1, "never": 1}
    a = active.set_index("active7")
    assert (int(a.loc[1, "eligible"]), int(a.loc[1, "replayed7"])) == (2, 1)
    assert (int(a.loc[0, "eligible"]), int(a.loc[0, "replayed7"])) == (2, 1)
    ar = artist.set_index("new_artist")
    assert int(ar.loc[1, "discoveries"]) == 3 and int(ar.loc[0, "discoveries"]) == 3


def test_duckdb():
    import listening_duckdb as L
    con = L.connect(threads=1, mem="1GB")
    df = pd.DataFrame(ROWS, columns=COLS)
    con.register("toy", df); con.register("cty", COUNTRY)
    L.prepare(con, "toy")
    c = L.core(con); x = L.extras(con, country_source="cty")
    check(c["monthly"], c["replay"], x["delay"], x["active"], x["artist"])
    assert c["quantiles"] == [4, 4, 11]
    groups = c["groups"].set_index("activity_group")
    assert (int(groups.loc["Q1", "plays"]), int(groups.loc["Q1", "discoveries"])) == (3, 2)
    assert (int(groups.loc["Q3", "plays"]), int(groups.loc["Q3", "discoveries"])) == (9, 4)
    assert "Q4" not in groups.index  # 11 is exactly Q3's upper boundary.
    cty = x["country"].set_index("country")
    assert int(cty.loc["TR", "discoveries"]) == 4 and int(cty.loc["DE", "eligible"]) == 1
    assert int(con.execute("select count(*) from ev where dsf >= 0").fetchone()[0]) == 15
    assert int(con.execute("select sum((rn=1)::INT) from ev").fetchone()[0]) == 8


@pytest.fixture(scope="module")
def spark():
    import listening_spark as L
    s = L.build_local_spark(threads=1, shuffle_partitions=2, driver_mem="1g", app="test")
    yield s


def test_spark(spark):
    import listening_spark as L
    ev = spark.createDataFrame(pd.DataFrame(ROWS, columns=COLS))
    e, users = L.prepare(ev)
    e = e.cache()
    c, q = L.core(e, users)
    x = L.extras(e, users, country=spark.createDataFrame(COUNTRY))
    check(c["monthly"].toPandas(), c["replay"].toPandas(), x["delay"].toPandas(),
          x["active"].toPandas(), x["artist"].toPandas())
    assert q == [4, 4, 11]
    groups = c["groups"].toPandas().set_index("activity_group")
    assert (int(groups.loc["Q1", "plays"]), int(groups.loc["Q1", "discoveries"])) == (3, 2)
    assert (int(groups.loc["Q3", "plays"]), int(groups.loc["Q3", "discoveries"])) == (9, 4)
    w = x["warmup"].toPandas().iloc[0]
    assert (int(w.plays_w0), int(w.disc_w0), int(w.plays_w30), int(w.disc_w30)) == (15, 8, 12, 6)
    assert (int(w.elig_w30), int(w.rep_w30)) == (4, 2)
    g = x["gaps"].toPandas().set_index("user_id")
    assert int(g.loc[1, "max_gap_days"]) == 40 and int(g.loc[2, "max_gap_days"]) == 35
    pu = x["per_user"].toPandas().set_index("user_id")
    assert pu.loc[1, "country"] == "TR" and int(pu.loc[1, "discoveries"]) == 4


def test_replay_boundaries_duckdb():
    import listening_duckdb as L
    con = L.connect(threads=1, mem="1GB")
    rows = [(1, 1, 1, 10, t(0, 10)),
            (1, 1, 1, 11, t(30, 10)), (1, 1, 1, 11, t(37, 10)),
            (1, 1, 1, 12, t(30, 11)), (1, 1, 1, 12, t(37, 11) + 1),
            (1, 1, 1, 13, t(30, 12)), (1, 1, 1, 13, t(30, 12, 30)),
            (1, 1, 1, 14, t(30, 13)), (1, 1, 1, 14, t(30, 13, 30) + 1),
            (1, 1, 1, 15, t(40, 13))]
    con.register("boundary_toy", pd.DataFrame(rows, columns=COLS))
    L.prepare(con, "boundary_toy")
    r = L.core(con)["replay"].iloc[0]
    assert int(r.eligible) == 4
    assert int(r.replayed7) == 3  # exact 7d, exact 30m and 30m+1s are within 7d.
    assert int(r.replayed7_30m) == 2  # exact 30m excluded; 30m+1s included.


def test_no_eligible_replay_duckdb():
    import listening_duckdb as L
    con = L.connect(threads=1, mem="1GB")
    con.register("no_eligible_toy", pd.DataFrame(ROWS, columns=COLS))
    L.prepare(con, "no_eligible_toy")
    r = L.core(con, warmup=1000)["replay"].iloc[0]
    assert (int(r.eligible), int(r.replayed7), int(r.replayed7_30m)) == (0, 0, 0)


def test_no_eligible_replay_spark(spark):
    import listening_spark as L
    ev = spark.createDataFrame(pd.DataFrame(ROWS, columns=COLS))
    e, users = L.prepare(ev)
    c, _ = L.core(e, users, warmup=1000)
    r = c["replay"].toPandas().iloc[0]
    assert (int(r.eligible), int(r.replayed7), int(r.replayed7_30m)) == (0, 0, 0)
