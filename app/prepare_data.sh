#!/bin/bash
set -euo pipefail

cd /app
source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON="$(which python)"
unset PYSPARK_PYTHON

if [[ ! -f a.parquet ]]; then
  echo "ERROR: Place a.parquet (Kaggle Wikipedia shard) in /app before running."
  echo "See https://www.kaggle.com/datasets/jjinho/wikipedia-20230701"
  exit 1
fi

export PARQUET_PATH="${PARQUET_PATH:-/app/a.parquet}"

rm -rf data
mkdir -p data

echo "Stage 1: parquet -> local data/*.txt (local Spark) ..."
spark-submit --master 'local[*]' prepare_data.py parquet

hdfs dfs -put -f a.parquet /

echo "Uploading text files to HDFS /data ..."
hdfs dfs -rm -r -f /data
hdfs dfs -mkdir -p /data
shopt -s nullglob
files=(data/*.txt)
if [[ ${#files[@]} -eq 0 ]]; then
  echo "ERROR: no data/*.txt after stage 1" >&2
  exit 1
fi
for f in "${files[@]}"; do
  hdfs dfs -put -f "$f" /data/
done
echo "Uploaded ${#files[@]} files to /data"

echo "Removing old /input/data if present ..."
hdfs dfs -rm -r -f /input/data

export HDFS_DOCS_GLOB="/data/*.txt"
export OUTPUT_RDD_PATH="/input/data"
export SPARK_MASTER="${SPARK_MASTER:-yarn}"

echo "Stage 2: HDFS /data -> /input/data (1 partition, YARN) ..."
spark-submit --master yarn \
  --deploy-mode client \
  --num-executors 1 \
  --executor-memory 1g \
  prepare_data.py tsv

echo "HDFS listing /data:"
hdfs dfs -ls /data | head

echo "HDFS /input/data:"
hdfs dfs -ls /input/data

echo "done data preparation!"
