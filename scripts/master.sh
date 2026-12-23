#!/bin/bash
set -euo pipefail
export SPARK_DAEMON_MEMORY="${SPARK_DAEMON_MEMORY:-256m}"
exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master --host "${SPARK_MASTER_HOST:-spark-master}" --port 7077 --webui-port 8080
