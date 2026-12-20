"""Single-node DuckDB baseline on a Dataproc node.

The first process on a cluster installs DuckDB/psutil; later sequential jobs
reuse those installed packages. Installation is outside all timers. The core
timer ends after the common monthly/replay/activity-group results are
materialized. With --analytics, the full timer also includes extra analyses and
their output materialization.
"""
import argparse
import glob
import hashlib
import json
import math
import numbers
import os
import shutil
import subprocess
import sys
import threading
import time

try:
    import duckdb
    import psutil
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "duckdb==1.1.3", "psutil"], check=True)
    import duckdb  # noqa: E402
    import psutil  # noqa: E402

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
ap.add_argument("--run-kind", choices=["cold", "warm"], default="cold")
ap.add_argument("--campaign", default="campaign2")
ap.add_argument("--dataset-version", default="unspecified")
ap.add_argument("--warmup", type=int, default=30)
a = ap.parse_args()


def dir_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for filename in files:
            try:
                total += os.path.getsize(os.path.join(root, filename))
            except OSError:
                pass
    return total


def failure_kind(message):
    lower = message.lower()
    if "temp_directory" in lower or "no space" in lower or "disk" in lower:
        return "disk_full"
    if "out of memory" in lower or "oom" in lower or "memory" in lower:
        return "out_of_memory"
    if "timeout" in lower:
        return "timeout"
    return "unknown"


def source_id():
    value = f"{a.parquet}|{a.users or ''}|{a.dataset_version}"
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def stage_complete(loc, needs_users):
    marker = os.path.join(loc, ".complete.json")
    try:
        with open(marker) as handle:
            value = json.load(handle)
        if value.get("source_id") != source_id() or value.get("dataset_version") != a.dataset_version:
            return False
        event_files = glob.glob(os.path.join(loc, "events", "*.parquet"))
        user_files = glob.glob(os.path.join(loc, "users", "*.parquet"))
        if not event_files or value.get("events") != len(event_files):
            return False
        if needs_users and (not user_files or value.get("users") != len(user_files)):
            return False
        return True
    except (OSError, ValueError, TypeError):
        return False


def stage_inputs():
    """Return event/user relations and explicit staging metrics.

    Only directories created by this process are eligible for cleanup. A local
    input path is never removed.
    """
    needs_users = bool(a.analytics and a.users)
    if not a.parquet.startswith("gs://"):
        return a.parquet, a.users if needs_users else None, 0.0, False, 0, None
    if a.run_kind == "cold":
        loc = f"/tmp/duck_stage_cold_{a.tag}_r{a.rep}_{os.getpid()}"
        policy = "gcs_to_unique_local_stage_then_read"
    else:
        loc = f"/tmp/duck_stage_warm_{source_id()}"
        policy = "reuse_versioned_local_stage_then_read"
    existed = stage_complete(loc, needs_users) if a.run_kind == "warm" else False
    started = time.perf_counter()
    if not existed:
        if a.run_kind == "warm" and os.path.exists(loc):
            shutil.rmtree(loc, ignore_errors=True)
        os.makedirs(loc, exist_ok=True)
        try:
            sources = [a.parquet] + ([a.users] if needs_users else [])
            subprocess.run(["gsutil", "-m", "-q", "cp", "-r", *sources, f"{loc}/"], check=True)
            if not glob.glob(os.path.join(loc, "events", "*.parquet")):
                raise RuntimeError("staging produced no event parquet files")
            if needs_users and not glob.glob(os.path.join(loc, "users", "*.parquet")):
                raise RuntimeError("staging produced no user parquet files")
            marker = os.path.join(loc, ".complete.json")
            temporary = f"{marker}.tmp.{os.getpid()}"
            with open(temporary, "w") as handle:
                json.dump({"source_id": source_id(), "dataset_version": a.dataset_version,
                           "events": len(glob.glob(os.path.join(loc, "events", "*.parquet"))),
                           "users": len(glob.glob(os.path.join(loc, "users", "*.parquet")))}, handle)
            os.replace(temporary, marker)
        except Exception:
            if os.path.exists(loc):
                shutil.rmtree(loc, ignore_errors=True)
            raise
    elapsed = 0.0 if existed else time.perf_counter() - started
    return (f"{loc}/events/*.parquet", f"{loc}/users/*.parquet" if needs_users else None, elapsed,
            existed, 0 if existed else dir_bytes(loc), (loc, policy))


def copy_outputs(output_dir):
    files = sorted(glob.glob(os.path.join(output_dir, "*.csv")))
    if a.out.startswith("gs://"):
        subprocess.run(["gsutil", "-m", "-q", "cp", *files, f"{a.out}/analytics/{a.tag}/"], check=True)
    else:
        destination = f"{a.out}/analytics/{a.tag}"
        os.makedirs(destination, exist_ok=True)
        for source in files:
            shutil.copy2(source, destination)


def write_record(rec):
    print(json.dumps(rec))
    with open("/tmp/rec.json", "w") as handle:
        handle.write(json.dumps(rec) + "\n")
    destination = f"{a.out}/runs/{a.tag}_r{a.rep}_{rec['ts']}"
    if a.out.startswith("gs://"):
        subprocess.run(["gsutil", "-q", "cp", "/tmp/rec.json", f"{destination}/part-00000"], check=True)
    else:
        os.makedirs(destination, exist_ok=True)
        shutil.copy2("/tmp/rec.json", f"{destination}/part-00000")


def result_fingerprint(common, quantiles):
    def normalize(value):
        if value is None:
            return None
        if hasattr(value, "item"):
            value = value.item()
        if isinstance(value, float):
            if math.isnan(value):
                return None
            return int(value) if value.is_integer() else round(value, 12)
        if isinstance(value, numbers.Integral):
            return int(value)
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return value
    payload = {}
    for name in ("monthly", "replay", "groups"):
        frame = common[name].copy()
        rows = [[normalize(value) for value in row] for row in frame.itertuples(index=False, name=None)]
        payload[name] = {"columns": list(frame.columns), "rows": sorted(rows, key=lambda row: json.dumps(row))}
    payload["quantiles"] = [int(x) for x in quantiles]
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


e2e_start = time.perf_counter()
disk_free_before_staging = shutil.disk_usage("/tmp").free
staging_dir = None
spill_dir = None
output_dir = None
con = None
poll_thread = None
stop_poll = [False]
peak_rss = [0]
peak_spill = [0]
disk_free_workload_start = None
free_min = [None]
rec = dict(tag=a.tag, rep=a.rep, cluster=a.cluster, engine="duckdb", threads=a.threads,
           mem_limit=a.mem, run_kind=a.run_kind, campaign=a.campaign, mode="analytics" if a.analytics else "core",
           dataset_version=a.dataset_version, warmup=a.warmup,
           pct=round(100 * a.frac_keep / a.frac_mod, 1) if a.frac_mod else 100.0,
           status="failed", error=None, failure_kind=None,
           data_staging_seconds=0.0, data_staging_bytes=0, data_staging_mb_per_s=None,
           staging_reused=False, staging_policy=None,
           core_end_to_end_seconds=None, full_end_to_end_seconds=None,
           workload_seconds=None, seconds=None, events=None)

try:
    stage_started = time.perf_counter()
    try:
        EV, US, staging_seconds, staging_reused, staged_bytes, staging_info = stage_inputs()
    except Exception as err:
        raise RuntimeError(f"input staging failed: {err!r}") from err
    rec.update(data_staging_seconds=round(staging_seconds, 2), data_staging_bytes=staged_bytes,
               data_staging_mb_per_s=round(staged_bytes / 2**20 / staging_seconds, 2)
               if staging_seconds else None, staging_reused=staging_reused,
               staging_policy=staging_info[1] if staging_info else "direct_local_read")
    staging_dir = staging_info[0] if staging_info else None

    spill_dir = f"/tmp/duck_spill_{a.tag}_r{a.rep}_{os.getpid()}"
    output_dir = f"/tmp/duck_out_{a.tag}_r{a.rep}_{os.getpid()}"
    os.makedirs(spill_dir, exist_ok=True)

    def poll():
        process = psutil.Process()
        index = 0
        while not stop_poll[0]:
            try:
                peak_rss[0] = max(peak_rss[0], process.memory_info().rss)
                free_min[0] = min(free_min[0], shutil.disk_usage(spill_dir).free)
                if index % 5 == 0:
                    peak_spill[0] = max(peak_spill[0], dir_bytes(spill_dir))
            except Exception:
                pass
            index += 1
            time.sleep(0.2)

    poll_thread = threading.Thread(target=poll, daemon=True)
    poll_thread.start()
    try:
        con = L.connect(threads=a.threads, mem=a.mem, temp_dir=spill_dir)
    except Exception as err:
        raise RuntimeError(f"DuckDB connection failed: {err!r}") from err

    workload_start = time.perf_counter()
    disk_free_workload_start = shutil.disk_usage(spill_dir).free
    free_min[0] = disk_free_workload_start
    L.prepare(con, f"read_parquet('{EV}')", a.frac_mod or None, a.frac_keep)
    core = L.core(con, a.warmup)
    # DuckDB returns materialized pandas frames; copy the common result objects
    # explicitly so the core boundary matches Spark's toPandas materialization.
    common = {name: core[name].copy(deep=True) for name in ("monthly", "replay", "groups")}
    events = int(con.execute("select count(*) from ev").fetchone()[0])
    users = int(con.execute("select count(*) from users").fetchone()[0])
    replay = common["replay"].iloc[0]
    core_end = time.perf_counter()
    rec.update(events=events, discoveries=int(common["monthly"].discoveries.sum()),
               warm_plays=int(common["monthly"].plays.sum()), eligible=int(replay.eligible),
               replayed7=int(replay.replayed7),
               users=users, activity_quantiles=[int(x) for x in core["quantiles"]],
               quantile_method="exact_nearest_rank", materialized_results=["monthly", "replay", "groups"],
               core_result_fingerprint=result_fingerprint(common, core["quantiles"]),
               seconds=round(core_end - workload_start, 2), workload_seconds=round(core_end - workload_start, 2),
               core_end_to_end_seconds=round(core_end - e2e_start, 2), status="ok")

    if a.analytics:
        x = L.extras(con, a.warmup, country_source=f"read_parquet('{US}')" if US else None)
        os.makedirs(output_dir, exist_ok=True)
        for key, value in {**core, **x}.items():
            if hasattr(value, "to_csv"):
                value.to_csv(f"{output_dir}/{key}.csv", index=False)
        import pandas as pd
        pd.DataFrame({"q": [0.25, 0.5, 0.75], "u_events": core["quantiles"]}).to_csv(
            f"{output_dir}/group_quantiles.csv", index=False)
        copy_outputs(output_dir)
    rec["full_end_to_end_seconds"] = round(time.perf_counter() - e2e_start, 2)
except Exception as err:
    message = repr(err)[:500]
    rec.update(status="failed", error=message, failure_kind=failure_kind(message))
    if rec["staging_policy"] is None:
        rec["data_staging_seconds"] = round(time.perf_counter() - stage_started, 2)
        rec["staging_policy"] = "staging_failed"
    if rec["workload_seconds"] is None:
        rec["workload_seconds"] = round(time.perf_counter() - e2e_start, 2)
        rec["seconds"] = rec["workload_seconds"]
    rec["full_end_to_end_seconds"] = round(time.perf_counter() - e2e_start, 2)
finally:
    stop_poll[0] = True
    if poll_thread:
        poll_thread.join(timeout=1)
    if con is not None:
        try:
            con.close()
        except Exception as err:
            rec["connection_close_error"] = repr(err)[:300]
    # Capture observations before deleting only our own temporary directories.
    rec["peak_rss_mb"] = round(peak_rss[0] / 2**20)
    rec["peak_spill_mb"] = round(peak_spill[0] / 2**20)
    rec["disk_free_mb_before_staging"] = round(disk_free_before_staging / 2**20)
    rec["disk_free_mb_start"] = round(disk_free_workload_start / 2**20) if disk_free_workload_start else None
    rec["disk_free_mb_min"] = round(free_min[0] / 2**20) if free_min[0] is not None else None
    rec["disk_free_mb_end"] = round(shutil.disk_usage("/tmp").free / 2**20)
    rec["spill_dir"] = spill_dir
    rec["staging_dir"] = staging_dir
    cleanup_errors = []
    for path, remove in ((spill_dir, True), (output_dir, True),
                         (staging_dir, a.run_kind == "cold")):
        if path and remove and os.path.exists(path):
            try:
                shutil.rmtree(path)
            except Exception as err:
                cleanup_errors.append(f"{path}: {err!r}")
    if cleanup_errors:
        rec["cleanup_error"] = "; ".join(cleanup_errors)[:500]
        if rec["status"] == "ok":
            rec["status"] = "cleanup_failed"
    rec["events_per_s"] = round(rec["events"] / rec["seconds"]) if rec.get("events") and rec.get("seconds") else None
    rec["events_per_workload_s"] = rec["events_per_s"]
    rec["events_per_end_to_end_s"] = (round(rec["events"] / rec["full_end_to_end_seconds"])
                                      if rec.get("events") and rec.get("full_end_to_end_seconds") else None)
    rec["events_per_data_staging_s"] = (round(rec["events"] / rec["data_staging_seconds"])
                                        if rec.get("events") and rec.get("data_staging_seconds") else None)
    rec["end_to_end_seconds"] = rec["full_end_to_end_seconds"]
    rec["events_per_core_end_to_end_s"] = (round(rec["events"] / rec["core_end_to_end_seconds"])
                                           if rec.get("events") and rec.get("core_end_to_end_seconds") else None)
    rec["ts"] = int(time.time())
    rec["run_id"] = f"{a.campaign}:{a.dataset_version}:{a.tag}:r{a.rep}:{rec['ts']}"
    write_record(rec)
    if rec["status"] != "ok":
        raise SystemExit(1)
