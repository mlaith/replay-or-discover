"""Reproducible, offline smoke test for the common metric implementation."""
import os
import pathlib
import subprocess
import sys

root = pathlib.Path(__file__).resolve().parents[1]
env = os.environ.copy()
env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
command = [sys.executable, "-m", "pytest", "-q", "code/test_metrics.py"]
print("$", " ".join(command))
raise SystemExit(subprocess.run(command, cwd=root, env=env).returncode)
