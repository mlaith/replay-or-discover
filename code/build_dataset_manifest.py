"""Build a reproducible manifest for the local campaign-2 parquet dataset."""
import argparse
import hashlib
import json
import os

import pyarrow.parquet as pq

ap = argparse.ArgumentParser()
ap.add_argument("--events-dir", default="data/events")
ap.add_argument("--users", default="task1/users.parquet")
ap.add_argument("--out", default="data/dataset_manifest_campaign2.json")
ap.add_argument("--sha256", action="store_true", help="stream file contents to calculate SHA-256")
a = ap.parse_args()


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def entry(path):
    metadata = pq.ParquetFile(path).metadata
    value = {"name": os.path.relpath(path), "bytes": os.path.getsize(path),
             "rows": metadata.num_rows, "row_groups": metadata.num_row_groups}
    if a.sha256:
        value["sha256"] = digest(path)
    return value


files = [os.path.join(a.events_dir, name) for name in sorted(os.listdir(a.events_dir))
         if name.endswith(".parquet")]
paths = files + ([a.users] if os.path.exists(a.users) else [])
manifest = {"dataset_version": "local-events-34-parquet-zstd", "campaign": "campaign2",
            "codec": "ZSTD", "event_file_count": len(files), "files": [entry(path) for path in paths],
            "sha256_streamed": bool(a.sha256)}
os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
with open(a.out, "w") as handle:
    json.dump(manifest, handle, indent=2)
    handle.write("\n")
print(json.dumps(manifest, indent=2))
