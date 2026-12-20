"""Inspect Parquet physical metadata without loading the complete dataset.

Examples:
  python inspect_parquet.py data/events --label local-pyarrow
  python inspect_parquet.py /tmp/cloud-events --label cloud-spark

The output is a JSON manifest suitable for comparing codecs, schemas, row
groups, encodings and file/partition layout after copying a cloud prefix
locally. It intentionally does not claim logical equivalence from metadata
alone; counts and benchmark reference metrics must also match.
"""
import argparse
import glob
import json
import os
from collections import Counter

import pyarrow.parquet as pq

ap = argparse.ArgumentParser()
ap.add_argument("path", help="directory, file or glob containing Parquet files")
ap.add_argument("--label", default="dataset")
ap.add_argument("--out", default=None, help="optional JSON manifest path")
a = ap.parse_args()

if os.path.isdir(a.path):
    paths = sorted(glob.glob(os.path.join(a.path, "**", "*.parquet"), recursive=True))
else:
    paths = sorted(glob.glob(a.path)) or [a.path]
if not paths:
    raise SystemExit(f"no Parquet files found under {a.path}")

compression = Counter()
encodings = Counter()
created_by = Counter()
schemas = Counter()
rows_per_file = []
row_groups_per_file = []
row_group_rows = []
row_group_bytes = []
file_names = []

for path in paths:
    pf = pq.ParquetFile(path)
    md = pf.metadata
    rows_per_file.append(md.num_rows)
    row_groups_per_file.append(md.num_row_groups)
    created_by[md.created_by or "unknown"] += 1
    schema = []
    for i, name in enumerate(md.schema.names):
        col_schema = md.schema.column(i)
        schema.append({"name": name, "physical_type": col_schema.physical_type,
                       "logical_type": str(col_schema.logical_type),
                       "max_definition_level": col_schema.max_definition_level,
                       "max_repetition_level": col_schema.max_repetition_level})
    schemas[json.dumps(schema, sort_keys=True)] += 1
    for row_group_index in range(md.num_row_groups):
        row_group = md.row_group(row_group_index)
        row_group_rows.append(row_group.num_rows)
        row_group_bytes.append(row_group.total_byte_size)
        for column_index in range(row_group.num_columns):
            column = row_group.column(column_index)
            compression[str(column.compression)] += 1
            for encoding in column.encodings:
                encodings[str(encoding)] += 1
    file_names.append(os.path.relpath(path, a.path if os.path.isdir(a.path) else os.path.dirname(path)))

manifest = {
    "label": a.label,
    "path": a.path,
    "files": len(paths),
    "bytes": sum(os.path.getsize(p) for p in paths),
    "rows": sum(rows_per_file),
    "rows_per_file": {"min": min(rows_per_file), "max": max(rows_per_file)},
    "row_groups": sum(row_groups_per_file),
    "row_groups_per_file": {"min": min(row_groups_per_file), "max": max(row_groups_per_file)},
    "row_group_rows": {"min": min(row_group_rows), "max": max(row_group_rows)},
    "row_group_bytes": {"min": min(row_group_bytes), "max": max(row_group_bytes)},
    "created_by": dict(created_by),
    "compression_by_column_chunk": dict(compression),
    "encodings_by_column_chunk": dict(encodings),
    "schemas": [{"count": count, "columns": json.loads(schema)} for schema, count in schemas.items()],
    "file_names": file_names,
}
print(json.dumps(manifest, sort_keys=True))
if a.out:
    with open(a.out, "w") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
