#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -x "$PWD/.tools/jdk/bin/java" ]]; then
  export JAVA_HOME="$PWD/.tools/jdk"
fi
export PATH="$PWD/.venv/bin:${JAVA_HOME:+$JAVA_HOME/bin:}$PATH"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export PYSPARK_SUBMIT_ARGS="--driver-memory 1g --conf spark.executor.memory=1g pyspark-shell"
export SPARK_LOCAL_IP=127.0.0.1
export MPLCONFIGDIR="$PWD/.cache/matplotlib"
export OPENBLAS_NUM_THREADS=2
export OMP_NUM_THREADS=2
export MKL_NUM_THREADS=2
export PYTHONHASHSEED=0
exec "$@"
