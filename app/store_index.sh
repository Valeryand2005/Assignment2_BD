#!/bin/bash
set -euo pipefail

cd /app
source .venv/bin/activate

export SCYLLA_HOST="${SCYLLA_HOST:-scylla-server}"
export SCYLLA_PORT="${SCYLLA_PORT:-9042}"

echo "Loading index from HDFS into ScyllaDB at ${SCYLLA_HOST}:${SCYLLA_PORT} ..."

hdfs dfs -cat /indexer/pipeline1/part-* /indexer/pipeline2/part-* | python3 load_index_to_scylla.py

echo "store_index.sh finished."
