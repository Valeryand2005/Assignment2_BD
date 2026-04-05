#!/bin/bash
# Optional: index one local UTF-8 file named <doc_id>_<title>.txt and update ScyllaDB.
set -euo pipefail

cd /app
source .venv/bin/activate

if [[ $# -lt 1 ]]; then
  echo "Usage: add_to_index.sh <local_file.txt>" >&2
  exit 1
fi

export SCYLLA_HOST="${SCYLLA_HOST:-scylla-server}"

python3 incremental_add.py "$1"
