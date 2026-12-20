"""Create a lightweight campaign summary from copied Cloud run JSON records."""
import argparse
import glob
import json
import os
import statistics

ap = argparse.ArgumentParser()
ap.add_argument("input", help="directory or glob containing run JSON/part files")
ap.add_argument("--out", default=None)
a = ap.parse_args()

paths = glob.glob(os.path.join(a.input, "**", "part-*"), recursive=True) + glob.glob(a.input)
records = []
for path in sorted(set(paths)):
    if not os.path.isfile(path):
        continue
    try:
        with open(path) as handle:
            value = json.loads(handle.readline())
        if isinstance(value, dict) and "status" in value:
            records.append(value)
    except (OSError, json.JSONDecodeError):
        continue

def median(values):
    return round(statistics.median(values), 3) if values else None

def dispersion(values):
    return round(statistics.pstdev(values), 3) if len(values) > 1 else 0.0 if values else None

groups = {}
for record in records:
    key = tuple(record.get(name, "unspecified") for name in
                ("campaign", "dataset_version", "run_kind", "cluster", "engine", "mode", "cache"))
    item = groups.setdefault(key, {"runs": 0, "success": 0, "failures": 0, "core_e2e": [], "core_rates": []})
    item["runs"] += 1
    if record.get("status") == "ok":
        item["success"] += 1
        if record.get("core_end_to_end_seconds") is not None:
            item["core_e2e"].append(record["core_end_to_end_seconds"])
        if record.get("events_per_core_end_to_end_s") is not None:
            item["core_rates"].append(record["events_per_core_end_to_end_s"])
    else:
        item["failures"] += 1
out = []
for key, item in groups.items():
    values = dict(zip(("campaign", "dataset_version", "run_kind", "cluster", "engine", "mode", "cache"), key))
    values.update({"runs": item["runs"], "success": item["success"], "failures": item["failures"],
                   "median_core_end_to_end_seconds": median(item["core_e2e"]),
                   "core_end_to_end_seconds_dispersion": dispersion(item["core_e2e"]),
                   "median_events_per_core_end_to_end_s": median(item["core_rates"]),
                   "successful_timed_runs": len(item["core_e2e"])})
    out.append(values)
result = {"records": len(records), "groups": sorted(out, key=lambda x: tuple(str(x[k]) for k in
              ("campaign", "dataset_version", "run_kind", "cluster", "engine", "mode", "cache")))}
text = json.dumps(result, indent=2)
if a.out:
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w") as handle:
        handle.write(text + "\n")
print(text)
