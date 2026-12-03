#!/usr/bin/env bash
# One-time setup of the WSL2 (Ubuntu) environment used for the laptop runs. No sudo needed.
set -e
python3 -m venv ~/venvs/bda
~/venvs/bda/bin/pip install -q pyspark duckdb==1.1.3 pyarrow pandas psutil pytest matplotlib install-jdk
~/venvs/bda/bin/python - <<'PY'
import jdk, os, glob
if not glob.glob(os.path.expanduser("~/.jdks/jdk-17*")):
    print(jdk.install("17", path=os.path.expanduser("~/.jdks")))
PY
ls ~/.jdks
~/venvs/bda/bin/python -c "import pyspark,duckdb,pyarrow;print(pyspark.__version__,duckdb.__version__,pyarrow.__version__)"
