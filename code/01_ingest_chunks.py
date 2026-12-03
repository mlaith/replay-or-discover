"""Steps 1-2: validate events.tsv and convert it to Parquet in byte-range chunks.

The 13.86 GB TSV is split into fixed-size BYTE RANGES (default 400 MB). Each range is
cut at line boundaries, parsed with PyArrow, validated, and written as its own Parquet
part. Only one chunk is in memory at a time, chunks are independent (they could be
ingested in parallel by several workers), and the job is resumable: parts that already
exist are skipped. A user sample (user_id % sample_mod == 0, complete histories) is also
written for fast development.

Usage: python 01_ingest_chunks.py <events.tsv> <out_dir> [chunk_mb] [time_budget_s] [sample_mod] [full_out_dir]
  sample_mod=10 -> sample keeps users with user_id % 10 == 0 (10% of users, complete histories)
"""
import sys, os, time, json, io, resource
import pyarrow as pa, pyarrow.csv as pacsv, pyarrow.parquet as pq, pyarrow.compute as pc

src, out = sys.argv[1], sys.argv[2]
S = (int(sys.argv[3]) if len(sys.argv) > 3 else 400) << 20
budget = float(sys.argv[4]) if len(sys.argv) > 4 else 1e9
MOD = int(sys.argv[5]) if len(sys.argv) > 5 else 10
FULL = sys.argv[6] if len(sys.argv) > 6 else f"{out}/events"
NAMES = ["user_id", "artist_id", "album_id", "track_id", "timestamp"]
SCHEMA = pa.schema([(n, pa.int64()) for n in NAMES])
for d in (FULL, f"{out}/sample", f"{out}/chunk_stats"): os.makedirs(d, exist_ok=True)
size = os.path.getsize(src); n_chunks = (size + S - 1) // S
t_start = time.time()

def read_range(f, i):
    lo, hi = i * S, min((i + 1) * S, size)
    f.seek(max(lo - 1, 0))
    if i > 0: f.readline()                 # finish the line that started in the previous chunk
    pos = f.tell()
    if pos >= hi: return b""
    data = f.read(hi - pos)
    if data and not data.endswith(b"\n"): data += f.readline()   # complete the last line
    if i == 0: data = data[data.index(b"\n") + 1:]                 # drop header
    return data

with open(src, "rb") as f:
    for i in range(n_chunks):
        part = f"{FULL}/part-{i:04d}.parquet"
        if os.path.exists(f"{out}/chunk_stats/{i:04d}.json"): continue
        if time.time() - t_start > budget: print("time budget reached"); break
        t0 = time.time()
        data = read_range(f, i); t_read = time.time() - t0
        tbl = pacsv.read_csv(pa.BufferReader(data),
              read_options=pacsv.ReadOptions(column_names=NAMES),
              parse_options=pacsv.ParseOptions(delimiter="\t"),
              convert_options=pacsv.ConvertOptions(column_types=SCHEMA))
        del data
        ts = tbl["timestamp"]; mn, mx = pc.min_max(ts).values()
        st = dict(chunk=i, rows=tbl.num_rows, nulls=sum(tbl[c].null_count for c in NAMES),
                  ts_min=mn.as_py(), ts_max=mx.as_py(),
                  ts_before_2005=pc.sum(pc.less(ts, 1104537600)).as_py() or 0,
                  ts_after_2014=pc.sum(pc.greater_equal(ts, 1420070400)).as_py() or 0,
                  max_ids={c: pc.max(tbl[c]).as_py() for c in NAMES[:4]})
        pq.write_table(tbl, part, compression="zstd")
        uid = tbl["user_id"]
        pq.write_table(tbl.filter(pc.equal(pc.subtract(uid, pc.multiply(pc.divide(uid, MOD), MOD)), 0)),
                       f"{out}/sample/part-{i:04d}.parquet", compression="zstd")
        st["read_s"] = round(t_read, 2); st["total_s"] = round(time.time() - t0, 2)
        st["peak_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
        json.dump(st, open(f"{out}/chunk_stats/{i:04d}.json", "w"))
        print(f"chunk {i+1}/{n_chunks}: {st['rows']:,} rows in {st['total_s']}s, rss {st['peak_rss_mb']} MB", flush=True)
