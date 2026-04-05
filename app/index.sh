#!/bin/bash
set -euo pipefail

cd /app

bash create_index.sh "${1:-/input/data}"
bash store_index.sh
