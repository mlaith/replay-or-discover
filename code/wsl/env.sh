# Source this inside WSL before running Spark/DuckDB:  source code/wsl/env.sh
export JAVA_HOME=$(ls -d ~/.jdks/jdk-17* | head -1)
export PATH="$JAVA_HOME/bin:$HOME/venvs/bda/bin:$PATH"
export PYSPARK_PYTHON=$HOME/venvs/bda/bin/python
export PYSPARK_DRIVER_PYTHON=$HOME/venvs/bda/bin/python
