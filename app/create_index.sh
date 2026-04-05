#!/bin/bash
set -euo pipefail

cd /app

INPUT="${1:-/input/data}"
STREAM_JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -1)"

echo "Cleaning HDFS temp and output paths ..."
hdfs dfs -rm -r -f /tmp/indexer/mr1 /tmp/indexer/mr2 /indexer/pipeline1 /indexer/pipeline2

echo "MapReduce pipeline 1: build inverted index (input: ${INPUT}) ..."
hadoop jar "$STREAM_JAR" \
  -D mapreduce.job.reduces=1 \
  -input "$INPUT" \
  -output /tmp/indexer/mr1 \
  -mapper "python3 mapper1.py" \
  -reducer "python3 reducer1.py" \
  -file mapreduce/mapper1.py \
  -file mapreduce/reducer1.py

hdfs dfs -mkdir -p /indexer/pipeline1
PART1=$(hdfs dfs -ls /tmp/indexer/mr1/part-* 2>/dev/null | awk '{print $8}' | head -1)
if [[ -z "${PART1:-}" ]]; then
  echo "No part-* files in /tmp/indexer/mr1" >&2
  exit 1
fi
hdfs dfs -cp -f "$PART1" /indexer/pipeline1/part-00000

echo "MapReduce pipeline 2: corpus statistics (N, avgdl) ..."
hadoop jar "$STREAM_JAR" \
  -D mapreduce.job.reduces=1 \
  -input /tmp/indexer/mr1 \
  -output /tmp/indexer/mr2 \
  -mapper "python3 mapper2.py" \
  -reducer "python3 reducer2.py" \
  -file mapreduce/mapper2.py \
  -file mapreduce/reducer2.py

hdfs dfs -mkdir -p /indexer/pipeline2
PART2=$(hdfs dfs -ls /tmp/indexer/mr2/part-* 2>/dev/null | awk '{print $8}' | head -1)
if [[ -z "${PART2:-}" ]]; then
  echo "No part-* files in /tmp/indexer/mr2" >&2
  exit 1
fi
hdfs dfs -cp -f "$PART2" /indexer/pipeline2/part-00000

echo "Indexer output:"
hdfs dfs -ls /indexer/pipeline1
hdfs dfs -ls /indexer/pipeline2

echo "create_index.sh finished."
