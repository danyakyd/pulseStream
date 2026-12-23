#!/bin/bash
set -euo pipefail

master="${SPARK_MASTER_URL:-spark://spark-master:7077}"
args=(
  --master "$master"
  --deploy-mode client
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8
  --repositories https://repo.maven.apache.org/maven2
  --driver-memory "${SPARK_DRIVER_MEMORY:-768m}"
  --conf "spark.driver.host=${SPARK_DRIVER_HOST:-spark-driver}"
  --conf spark.driver.bindAddress=0.0.0.0
  --conf spark.driver.port=7078
  --conf spark.driver.blockManager.port=7079
  --conf spark.driver.maxResultSize=96m
  --conf spark.scheduler.mode=FAIR
  --conf spark.jars.ivy=/ivy
  --conf spark.ui.port=4040
)

case "$master" in
  local|local\[*\])
    ;;
  spark://*)
    args+=(--executor-memory "${SPARK_EXECUTOR_MEMORY:-512m}"
           --executor-cores 1
           --total-executor-cores "${SPARK_TOTAL_CORES:-2}"
           --conf spark.scheduler.minRegisteredResourcesRatio=1.0
           --conf spark.scheduler.maxRegisteredResourcesWaitingTime=60s)
    ;;
  *)
    echo "Unsupported Spark master: $master" >&2
    exit 2
    ;;
esac
exec spark-submit "${args[@]}" /app/spark_job.py
