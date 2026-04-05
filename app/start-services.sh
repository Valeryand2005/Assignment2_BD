#!/bin/bash
# Runs on the master node only

set -euo pipefail

"$HADOOP_HOME/sbin/start-dfs.sh"
"$HADOOP_HOME/sbin/start-yarn.sh"
mapred --daemon start historyserver

jps -lm
hdfs dfsadmin -report || true
hdfs dfsadmin -safemode leave || true

hdfs dfs -mkdir -p /apps/spark/jars
hdfs dfs -chmod 744 /apps/spark/jars

hdfs dfs -put -f /usr/local/spark/jars/* /apps/spark/jars/ 2>/dev/null || true
hdfs dfs -chmod -R +rx /apps/spark/jars/ 2>/dev/null || true

scala -version || true
jps -lm

hdfs dfs -mkdir -p /user/root
