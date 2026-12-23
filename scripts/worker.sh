#!/bin/bash
set -euo pipefail
export SPARK_DAEMON_MEMORY="${SPARK_DAEMON_MEMORY:-256m}"
args=(--cores 1 --memory "${SPARK_WORKER_MEMORY:-768m}" --webui-port 8081)
host="${SPARK_WORKER_HOST:-$(hostname -i | awk '{print $1}')}"
args+=(--host "$host")
exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker "${args[@]}" "${SPARK_MASTER_URL:-spark://spark-master:7077}"
