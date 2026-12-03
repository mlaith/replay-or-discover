"""Ingestion experiment: throughput and peak memory of TSV -> Parquet for one configuration,
measured over a fixed time window (the device shell limits each call to ~3 minutes).

usage: python 02_ingest_bench.py <events.tsv> <out_dir> <chunk_mb> <start_gb> <seconds> <workers>
Each worker w processes byte-range chunks start, start+workers, ... (chunk index = start_idx + w + k*workers).
Prints one JSON line: bytes/rows processed, wall time, MB/s, rows/s, peak RSS per worker.
"""
import sys, os, time, json, resource, multiprocessing as mp
import pyarrow as pa, pyarrow.csv as pacsv, pyarrow.parquet as pq

NAMES = ["user_id", "artist_id", "album_id", "track_id", "timestamp"]
SCHEMA = pa.schema([(n, pa.int64()) for n in NAMES])


def read_range(f, lo, hi, size):
    f.seek(max(lo - 1, 0))
    if lo > 0: f.readline()
    pos = f.tell()
    if pos >= hi: return b""
    data = f.read(min(hi, size) - pos)
    if data and not data.endswith(b"\n"): data += f.readline()
    if lo == 0: data = data[data.index(b"\n") + 1:]
    return data


def worker(args):
    src, out, S, first, step, deadline, wid = args
    size = os.path.getsize(src); done_b = done_r = 0; i = first
    with open(src, "rb") as f:
        while time.time() < deadline and i * S < size:
            data = read_range(f, i * S, (i + 1) * S, size)
            t = pacsv.read_csv(pa.BufferReader(data), read_options=pacsv.ReadOptions(column_names=NAMES),
                               parse_options=pacsv.ParseOptions(delimiter="\t"),
                               convert_options=pacsv.ConvertOptions(column_types=SCHEMA))
            p = f"{out}/w{wid}-{i}.parquet"
            pq.write_table(t, p, compression="zstd"); os.remove(p)
            done_b += len(data); done_r += t.num_rows; del data, t
            i += step
    return dict(bytes=done_b, rows=done_r, peak_rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024))


if __name__ == "__main__":
    src, out, mb, start_gb, secs, nw = sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5]), int(sys.argv[6])
    os.makedirs(out, exist_ok=True); S = mb << 20
    first = int(start_gb * 2**30) // S
    t0 = time.time(); deadline = t0 + secs
    with mp.get_context("fork").Pool(nw) as pool:
        res = pool.map(worker, [(src, out, S, first + w, nw, deadline, w) for w in range(nw)])
    wall = time.time() - t0
    b = sum(r["bytes"] for r in res); n = sum(r["rows"] for r in res)
    print(json.dumps(dict(chunk_mb=mb, workers=nw, start_gb=start_gb, wall_s=round(wall, 1), mb=round(b / 2**20),
                          rows=n, mb_per_s=round(b / 2**20 / wall, 1), rows_per_s=round(n / wall),
                          est_full_file_s=round(13860791375 / (b / wall)), peak_rss_mb_per_worker=[r["peak_rss_mb"] for r in res])))
