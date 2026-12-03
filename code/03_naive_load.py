"""Naive baseline: load the whole TSV into memory at once (pandas or pyarrow) and report what happens.
A watchdog records peak RSS every 0.2 s; the result is written even if the loader is killed by the OS.
usage: python 03_naive_load.py <events.tsv> <pandas|pyarrow> <log.jsonl>"""
import sys, time, json, subprocess, psutil
src, lib, log = sys.argv[1:4]
code = {"pandas": f"import pandas as pd; df = pd.read_csv('{src}', sep='\\t', dtype='int64'); print(len(df))",
        "pyarrow": f"import pyarrow.csv as c; t = c.read_csv('{src}', parse_options=c.ParseOptions(delimiter='\\t')); print(t.num_rows)"}[lib]
t0 = time.time(); p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
ps = psutil.Process(p.pid); peak = 0
while p.poll() is None:
    try: peak = max(peak, ps.memory_info().rss)
    except psutil.Error: pass
    time.sleep(0.2)
out, err = p.communicate()
rec = dict(method=f"naive_{lib}", returncode=p.returncode, seconds=round(time.time() - t0, 1),
           peak_rss_mb=round(peak / 2**20), total_ram_mb=round(psutil.virtual_memory().total / 2**20),
           result=(out.decode().strip() or err.decode().strip().splitlines()[-1:] or ["killed by OS (SIGKILL)"])[-1][:200])
print(json.dumps(rec)); open(log, "a").write(json.dumps(rec) + "\n")
