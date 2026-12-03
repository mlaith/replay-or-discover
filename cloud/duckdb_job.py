"""Single-node DuckDB baseline on a Dataproc node (runs on the driver; Spark is only the launcher).
Copies the Parquet to local disk, runs the same metrics as Spark with a given thread count and
memory limit, and records runtime + peak RSS. With --analytics it also writes CSVs for the
Spark/DuckDB parity check.

usage: duckdb_job.py --parquet gs://B/parquet/events --users gs://B/parquet/users --out gs://B/results
                     --tag T --threads 4 --mem 8GB [--frac-mod 4 --frac-keep 1] [--analytics]
"""
import argparse, json, os, subprocess, sys, threading, time

subprocess.run([sys.executable, "-m", "pip", "install", "-q", "duckdb==1.1.3", "psutil"], check=True)
import psutil, duckdb  # noqa: E402
import listening_duckdb as L  # noqa: E402

ap = argparse.ArgumentParser()
for k in ("--parquet", "--users", "--out", "--tag", "--mem"):
    ap.add_argument(k)
ap.add_argument("--cluster", default="?")
ap.add_argument("--rep", type=int, default=1)
ap.add_argument("--threads", type=int, default=1)
ap.add_argument("--frac-mod", type=int, default=0)
ap.add_argument("--frac-keep", type=int, default=0)
ap.add_argument("--analytics", action="store_true")
a = ap.parse_args()

if a.parquet.startswith("gs://"):
    loc = "/tmp/bda_parquet"
    if not os.path.exists(f"{loc}/events"):
        os.makedirs(loc, exist_ok=True)
        subprocess.run(["bash", "-c", f"gsutil -m -q cp -r {a.parquet} {a.users} {loc}/"], check=True)
    EV, US = f"{loc}/events/*.parquet", f"{loc}/users/*.parquet"
else:  # local test
    EV, US = a.parquet, a.users

peak = [0]; spill = [0]; stop = [False]
def dir_bytes(d):
    tot = 0
    for root, _, files in os.walk(d):
        for f in files:
            try: tot += os.path.getsize(os.path.join(root, f))
            except OSError: pass
    return tot
def poll():
    me = psutil.Process(); i = 0
    while not stop[0]:
        try: peak[0] = max(peak[0], me.memory_info().rss)
        except Exception: pass
        if i % 5 == 0: spill[0] = max(spill[0], dir_bytes("/tmp/duck_spill"))
        i += 1; time.sleep(0.2)
threading.Thread(target=poll, daemon=True).start()

con = L.connect(threads=a.threads, mem=a.mem, temp_dir="/tmp/duck_spill")
t0 = time.time()
rec = dict(tag=a.tag, rep=a.rep, cluster=a.cluster, engine="duckdb", threads=a.threads, mem_limit=a.mem,
           pct=round(100 * a.frac_keep / a.frac_mod, 1) if a.frac_mod else 100.0)
try:
    L.prepare(con, f"read_parquet('{EV}')", a.frac_mod or None, a.frac_keep)
    c = L.core(con)
    rec["seconds"] = round(time.time() - t0, 2)
    rec["events"] = int(con.execute("select count(*) from ev").fetchone()[0])
    r = c["replay"].iloc[0]
    rec.update(discoveries=int(c["monthly"].discoveries.sum()), warm_plays=int(c["monthly"].plays.sum()),
               eligible=int(r.eligible), replayed7=int(r.replayed7), events_per_s=round(rec["events"] / rec["seconds"]))
    if a.analytics:
        x = L.extras(con, country_source=f"read_parquet('{US}')")
        os.makedirs("/tmp/duck_out", exist_ok=True)
        for k, v in {**c, **x}.items():
            v.to_csv(f"/tmp/duck_out/{k}.csv", index=False)
        if a.out.startswith("gs://"):
            subprocess.run(["bash", "-c", f"gsutil -m -q cp /tmp/duck_out/*.csv {a.out}/analytics/{a.tag}/"], check=True)
        else:
            os.makedirs(f"{a.out}/analytics/{a.tag}", exist_ok=True)
            subprocess.run(["bash", "-c", f"cp /tmp/duck_out/*.csv {a.out}/analytics/{a.tag}/"], check=True)
    rec["status"] = "ok"
except Exception as err:
    rec["status"] = "failed"; rec["error"] = repr(err)[:300]; rec["seconds"] = round(time.time() - t0, 2)
stop[0] = True
rec["peak_rss_mb"] = round(peak[0] / 2**20)
rec["peak_spill_mb"] = round(spill[0] / 2**20)
rec["ts"] = int(time.time())
print(json.dumps(rec))
with open("/tmp/rec.json", "w") as f:
    f.write(json.dumps(rec) + "\n")
dst = f"{a.out}/runs/{a.tag}_r{a.rep}_{rec['ts']}"
if a.out.startswith("gs://"):
    subprocess.run(["bash", "-c", f"gsutil -q cp /tmp/rec.json {dst}/part-00000"], check=True)
else:
    os.makedirs(dst, exist_ok=True); subprocess.run(["cp", "/tmp/rec.json", f"{dst}/part-00000"], check=True)
