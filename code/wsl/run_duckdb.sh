#!/usr/bin/env bash
# DuckDB job inside WSL.  usage: run_duckdb.sh <args for cloud/duckdb_job.py...>
source "$(dirname "$0")/env.sh"
cd cloud && python duckdb_job.py "$@"
