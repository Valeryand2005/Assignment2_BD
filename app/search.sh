#!/bin/bash
set -euo pipefail

cd /app
source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON="$(which python)"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

Q="${*:-}"
if [[ -z "$Q" ]]; then
  echo "Usage: search.sh <query text>" >&2
  exit 1
fi

export SPARK_MASTER="${SPARK_MASTER:-yarn}"
export SCYLLA_HOST="${SCYLLA_HOST:-scylla-server}"

# Pass query as argv — stdin often does not reach the driver under YARN spark-submit (would hang on sys.stdin.read()).
spark-submit \
  --master yarn \
  --deploy-mode client \
  --num-executors 1 \
  --executor-memory 1g \
  --conf spark.yarn.submit.waitAppCompletion=true \
  query.py "$Q"
