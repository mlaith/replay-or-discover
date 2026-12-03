"""Ingestion experiment over the WHOLE file (replaces the fixed-window estimates of 02_ingest_bench.py).

The 13.86 GB TSV is cut into byte-range chunks (lines never split). Each chunk is read, parsed with PyArrow,
and written as zstd Parquet. The run is resumable so it can be done in several shell calls: every call
("segment") processes chunks until a time budget, records its wall time, and the next call continues.
Total time = sum of segment wall times (includes Python start-up per segment, so slightly pessimistic).

usage: python 04_ingest_full.py <events.tsv> <state_dir> <chunk_mb> <workers> <budget_s>
       python 04_ingest_full.py --summary <state_dir>
"""
import sys, os, time, json, glob, resource, multiprocessing as mp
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
    src, st, S, todo, deadline = args
    size = os.path.getsize(src); done = []
    with open(src, "rb") as f:
        for i in todo:
            if time.time() >= deadline: break
            t0 = time.time(); data = read_range(f, i * S, (i + 1) * S, size)
            t1 = time.time()
            t = pacsv.read_csv(pa.BufferReader(data), read_options=pacsv.ReadOptions(column_names=NAMES),
                               parse_options=pacsv.ParseOptions(delimiter="\t"),
                               convert_options=pacsv.ConvertOptions(column_types=SCHEMA))
            t2 = time.time(); p = f"{st}/tmp-{i}.parquet"
            pq.write_table(t, p, compression="zstd"); pbytes = os.path.getsize(p); os.remove(p)
            t3 = time.time()
            rec = dict(chunk=i, bytes=len(data), rows=t.num_rows, parquet_bytes=pbytes, read_s=t1 - t0,
                       parse_s=t2 - t1, write_s=t3 - t2, rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024)
            del data, t
            json.dump(rec, open(f"{st}/chunk-{i:04d}.json", "w")); done.append(i)
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


if __name__ == "__main__":
    if sys.argv[1] == "--summary":
        st = sys.argv[2]; C = [json.load(open(p)) for p in sorted(glob.glob(f"{st}/chunk-*.json"))]
        S = [json.load(open(p)) for p in sorted(glob.glob(f"{st}/segment-*.json"))]
        cfg = json.load(open(f"{st}/config.json"))
        tot_s = sum(s["wall_s"] for s in S); b = sum(c["bytes"] for c in C)
        print(json.dumps(dict(**cfg, chunks=len(C), rows=sum(c["rows"] for c in C), tsv_bytes=b,
              parquet_bytes=sum(c["parquet_bytes"] for c in C), segments=len(S), total_s=round(tot_s, 1),
              mb_per_s=round(b / 1e6 / tot_s, 1), rows_per_s=round(sum(c["rows"] for c in C) / tot_s),
              read_s=round(sum(c["read_s"] for c in C), 1), parse_s=round(sum(c["parse_s"] for c in C), 1),
              write_s=round(sum(c["write_s"] for c in C), 1),
              peak_rss_gb_per_worker=round(max(s["peak_rss_max"] for s in S) / 1e9, 2),
              peak_rss_gb_total=round(max(s["peak_rss_sum"] for s in S) / 1e9, 2))))
        sys.exit()
    src, st, mb, nw, budget = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5])
    os.makedirs(st, exist_ok=True); S = mb * 2**20; size = os.path.getsize(src)
    json.dump(dict(chunk_mb=mb, workers=nw), open(f"{st}/config.json", "w"))
    n = (size + S - 1) // S
    left = [i for i in range(n) if not os.path.exists(f"{st}/chunk-{i:04d}.json")]
    if not left: print("complete"); sys.exit()
    t0 = time.time(); deadline = t0 + budget
    with mp.get_context("fork").Pool(nw) as pool:
        rss = pool.map(worker, [(src, st, S, left[w::nw], deadline) for w in range(nw)])
    wall = time.time() - t0
    k = len(glob.glob(f"{st}/segment-*.json"))
    json.dump(dict(wall_s=wall, peak_rss_max=max(rss), peak_rss_sum=sum(rss)), open(f"{st}/segment-{k:03d}.json", "w"))
    print(f"segment {k}: {wall:.0f}s, {n - len(left)} -> {sum(1 for i in range(n) if os.path.exists(f'{st}/chunk-{i:04d}.json'))}/{n} chunks")
