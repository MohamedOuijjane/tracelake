#!/usr/bin/env bash
# Submit a job from spark/jobs to the local cluster.
# Usage (inside spark-master): bash /opt/tracelake/spark/submit.sh <job_name> [job args]
#
# Every job takes at most SPARK_CORES_MAX cores (default 1). Without that cap a job takes every
# core of the worker, so the Bronze stream blocked all batch jobs. The worker has 2 cores: the
# Bronze stream and one batch job run side by side, and further batch jobs wait for a free core.
# Memory can be lowered per job with SPARK_EXECUTOR_MEMORY and SPARK_DRIVER_MEMORY.
set -euo pipefail

JOB="${1:?usage: submit.sh <job_name> [args]}"
shift

# Keep in sync with spark/common/spark_session.py
PACKAGES="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4"

exec "${SPARK_HOME:-/opt/spark}/bin/spark-submit" \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.cores.max="${SPARK_CORES_MAX:-1}" \
  --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-1g}" \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-768m}" \
  "/opt/tracelake/spark/jobs/${JOB}.py" "$@"
