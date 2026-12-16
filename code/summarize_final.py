"""Collect every benchmark record into tidy CSVs in results/final/.
Run from the project root:  python code/summarize_final.py
Inputs: results/bench_laptop/{runs,time,ingest.jsonl}, cloud_results/runs (copied from the bucket)."""
import csv, glob, json, os, re, statistics as st, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "results/final"; OUT.mkdir(parents=True, exist_ok=True)


def load(pattern):
    recs = []
    for f in glob.glob(str(ROOT / pattern)):
        try:
            recs.append(json.loads(open(f, encoding="utf-8-sig").read().strip().splitlines()[0]))
        except Exception:
            pass
    return recs


def write(name, rows):
    if not rows:
        print("no rows for", name); return
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(OUT / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, keys); w.writeheader(); w.writerows(rows)
    print(f"{name}: {len(rows)} rows")


def agg(recs, key, extra=()):
    groups = {}
    for r in recs:
        groups.setdefault(key(r), []).append(r)
    rows = []
    for k, g in sorted(groups.items()):
        s = sorted(x["seconds"] for x in g)
        names = extra[0] if extra else ("group",)
        row = dict(zip(names, k if isinstance(k, tuple) else (k,)))
        row.update(n=len(s), median_s=round(st.median(s), 1), min_s=round(s[0], 1), max_s=round(s[-1], 1),
                   spread_pct=round(100 * (s[-1] - s[0]) / st.median(s), 1))
        ev = g[0].get("events")
        if ev:
            row.update(events=ev, events_per_s_median=round(ev / st.median(s)))
        for f in extra[1:]:
            vals = [x.get(f) for x in g if x.get(f) is not None]
            if vals:
                row[f + "_max"] = max(vals)
        rows.append(row)
    return rows


# ---- 1. laptop Spark grid (threads x pct) + peak RSS from /usr/bin/time ----
lap = load("results/bench_laptop/runs/spark_t*/part-00000")
for r in lap:
    t = ROOT / f"results/bench_laptop/time/{r['tag']}_r{r['rep']}.txt"
    if t.exists():
        m = re.search(r"Maximum resident set size \(kbytes\): (\d+)", t.read_text())
        r["peak_rss_mb"] = round(int(m[1]) / 1024) if m else None
    r["threads"] = int(re.search(r"_t(\d+)_", r["tag"])[1])
rows = agg(lap, lambda r: (r["pct"], r["threads"]), (("pct", "threads"), "peak_rss_mb", "spill_disk_mb"))
base = {r["pct"]: r["median_s"] for r in rows if r["threads"] == 1}
for r in rows:
    r["speedup_vs_1thread"] = round(base[r["pct"]] / r["median_s"], 2)
write("laptop_spark_grid.csv", rows)

# ---- cloud records ----
cloud = load("cloud_results/runs/*/part-00000")
spark = [r for r in cloud if r.get("mode") == "core" and "_spark_" in r.get("tag", "")]
tune = [r for r in cloud if "_tune_" in r.get("tag", "")]
duck = [r for r in cloud if r.get("engine") == "duckdb"]
other = [r for r in cloud if r not in spark + tune + duck]

# ---- 2. cluster scaling (cluster x pct) ----
CORES = {"SN2": 2, "SN4": 4, "C2x2": 4, "C3x2": 6}
MACH = {"SN2": "1x n2-highmem-2 (2 vCPU, 16 GB)", "SN4": "1x n2-standard-4 (4 vCPU, 16 GB)",
        "C2x2": "master + 2x n2-standard-2 workers", "C3x2": "master + 3x n2-standard-2 workers"}
rows = agg(spark, lambda r: (r["cluster"], r["pct"]),
           (("cluster", "pct"), "sum_exec_rss_mb", "max_exec_rss_mb", "shuffle_write_mb", "spill_disk_mb", "gc_time_s"))
b = {r["pct"]: r["median_s"] for r in rows if r["cluster"] == "SN2"}
for r in rows:
    r["executor_cores"] = CORES.get(r["cluster"]); r["machines"] = MACH.get(r["cluster"])
    if r["pct"] in b:
        r["speedup_vs_SN2"] = round(b[r["pct"]] / r["median_s"], 2)
write("cluster_spark_scaling.csv", rows)

# ---- 3. tuning on C3x2 at 50% (default = the C3x2_spark_50 runs) ----
d = [r for r in spark if r["cluster"] == "C3x2" and r["pct"] == 50.0]
tune_rows = agg(tune + [dict(x, tag="C3x2_default(AQE on, 1000 partitions)_50") for x in d],
                lambda r: r["tag"], (("setting",), "shuffle_write_mb", "spill_disk_mb", "gc_time_s"))
dm = next(r["median_s"] for r in tune_rows if "default" in r["setting"])
for r in tune_rows:
    r["vs_default_pct"] = round(100 * (r["median_s"] - dm) / dm, 1)
write("cluster_tuning_C3x2_50pct.csv", tune_rows)

# ---- 4. DuckDB baselines (memory limit, peak RSS, spill) ----
rows = agg([r for r in duck if r.get("status") == "ok" and r.get("seconds")],
           lambda r: (r["tag"], r["pct"], r.get("mem_limit")), (("tag", "pct", "mem_limit"), "peak_rss_mb", "peak_spill_mb"))
s4 = {}
for r in spark:
    if r["cluster"] == "SN4":
        s4.setdefault(r["pct"], []).append(r["seconds"])
for r in rows:
    if r["pct"] in s4:
        r["spark_same_machine_median_s"] = round(st.median(s4[r["pct"]]), 1)
        r["duckdb_speedup_vs_spark"] = round(r["spark_same_machine_median_s"] / r["median_s"], 2)
write("duckdb_baselines_SN4.csv", rows)
write("duckdb_failed_runs.csv", [r for r in duck if r.get("status") != "ok"])

# ---- 5. ingestion: cluster (wf1) + laptop whole-file test ----
ing = [dict(r, where="Dataproc C3x2 (Spark TSV->Parquet)") for r in other if r.get("tag") == "ingest"]
lap_ing = []
p = ROOT / "results/bench_laptop/ingest.jsonl"
if p.exists():
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                lap_ing.append(dict(json.loads(line), where="laptop WSL2"))
            except Exception:
                pass
write("ingestion.csv", ing + lap_ing)

# ---- 6. full analytics + parity ----
an = [r for r in other if r.get("mode") == "analytics"]
par = []
lapfull = ROOT / "results/full/summary.json"
lf = json.load(open(lapfull, encoding="utf-8-sig")) if lapfull.exists() else {}
for r in an:
    for k in ("discoveries", "warm_plays", "eligible", "replayed7"):
        par.append(dict(run=r["tag"], metric=k, cluster_value=r.get(k), laptop_full_value=lf.get(k),
                        identical=r.get(k) == lf.get(k)))
    par.append(dict(run=r["tag"], metric="seconds_total(core+extras)", cluster_value=round(r["seconds"] + (r.get("extra_seconds") or 0), 1)))
write("analytics_parity.csv", par)
cons = {}
for r in lap + spark:
    cons.setdefault(r["pct"], set()).add((r.get("discoveries"), r.get("eligible"), r.get("replayed7")))
for r in duck:
    if r.get("status") == "ok":
        cons.setdefault(r["pct"], set()).add((r.get("discoveries"), r.get("eligible"), r.get("replayed7")))
write("consistency_check.csv", [dict(pct=k, distinct_results=len(v), values=sorted(v, key=str)) for k, v in sorted(cons.items())])
write("all_cloud_runs_raw.csv", [{k: v for k, v in r.items() if not isinstance(v, (dict, list))} for r in cloud])
write("all_laptop_runs_raw.csv", [{k: v for k, v in r.items() if not isinstance(v, (dict, list))} for r in lap])
