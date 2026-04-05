#!/bin/bash
# Do not use "set -e": any failed step (ssh, HDFS, pip, Scylla wait) would kill the container before "exec bash".
set -uo pipefail

cd /app

service ssh restart || true

bash start-services.sh || echo "[app.sh] WARNING: start-services.sh had errors — check output above."

if [[ ! -d .venv ]]; then
  python3 -m venv .venv || echo "[app.sh] WARNING: venv creation failed."
fi
# shellcheck source=/dev/null
source .venv/bin/activate || true
pip install --upgrade pip || true
pip install -r requirements.txt || echo "[app.sh] WARNING: pip install failed."
venv-pack -o .venv.tar.gz || true

wait_scylla() {
  python3 << 'PY'
import os
import sys
import time
from cassandra.cluster import Cluster

host = os.environ.get("SCYLLA_HOST", "scylla-server")
for i in range(120):
    try:
        c = Cluster([host], port=9042, connect_timeout=5)
        s = c.connect()
        s.shutdown()
        c.shutdown()
        print("Scylla is up.")
        sys.exit(0)
    except Exception as e:
        print("Waiting for Scylla... ({}/120)".format(i + 1), e)
        time.sleep(2)
print("Scylla did not become ready in time — continue anyway; run index/store when Scylla is up.", file=sys.stderr)
sys.exit(0)
PY
}

export SCYLLA_HOST="${SCYLLA_HOST:-scylla-server}"
wait_scylla

# Do not exit the container if indexing fails (e.g. bad/missing parquet); fix and re-run inside the container.
if [[ -f prepare_data.sh ]]; then
  bash prepare_data.sh || echo "[app.sh] WARNING: prepare_data.sh failed — check logs above."
fi

if [[ -f index.sh ]]; then
  bash index.sh || echo "[app.sh] WARNING: index.sh failed — check logs above."
fi

if [[ -f search.sh ]]; then
  bash search.sh "science history" || echo "[app.sh] WARNING: search.sh failed — check logs above."
fi

exec bash
