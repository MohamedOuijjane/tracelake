#!/usr/bin/env bash
# Submit a job from spark/jobs to the local cluster.
# Usage (inside spark-master): bash /opt/tracelake/spark/submit.sh <job_name> [job args]
#
# Every job takes at most SPARK_CORES_MAX cores (default 1). Without that cap a job takes every
# core of the worker, so the Bronze stream blocked all batch jobs. The worker has 2 cores: the
# Bronze stream and one batch job run side by side, and further batch jobs wait for a free core.
# Executor memory defaults to 768m: the worker container (2560m) holds the worker daemon, the
# Bronze executor (512m heap) and one batch executor, each executor with 250 to 350m of JVM
# memory outside the heap. With a 1g batch executor the container was killed for lack of memory.
# Set SPARK_EXECUTOR_MEMORY=1g for a full day rebuild while Bronze is stopped.
set -euo pipefail

JOB="${1:?usage: submit.sh <job_name> [args]}"
shift

# The master and Airflow share a directory on this Compose host. Hold the lock
# across spark-submit, including Ivy resolution, and let the kernel release it.
# Shared batch locks exclude the live loop even if it starts after Airflow's check.
lock=()
if [[ -n "${TRACELAKE_LOOP_LOCK:-}" ]]; then
  case "$JOB" in
    pipeline_loop) lock=(flock -n -E 75 "$TRACELAKE_LOOP_LOCK") ;;
    hudi_maintenance|train_anomaly_model|gold_red_metrics|silver_spans|silver_service_calls|gold_dependency_graph|anomaly_detection)
      lock=(flock -s -n -E 75 "$TRACELAKE_LOOP_LOCK") ;;
  esac
fi

# Canonical writers register compatible new tables by default. argparse accepts
# an explicit job argument after this default, so controlled tests can select a catalog.
case "$JOB" in
  pipeline_loop|silver_spans|silver_service_calls|gold_red_metrics|gold_dependency_graph|anomaly_detection|predict_red_metrics)
    set -- --hive-metastore-uri "${HIVE_METASTORE_URI:-thrift://hive-metastore:9083}" "$@"
    ;;
esac

# Keep in sync with spark/common/spark_session.py
PACKAGES="org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4"
# The Hudi bundle must also be on the driver and executor class path. Loaded only through
# --packages, its classes sit in a child class loader that Avro does not see, and reading a
# Hudi log file with a delete block (MoR tables, and the metadata table of every table) fails
# with "GenericData$Record cannot be cast to HoodieDeleteRecordList". --packages puts the jar
# in the Ivy cache. Executors use the volume shared with spark-master.
HUDI_BUNDLE_NAME=org.apache.hudi_hudi-spark3.5-bundle_2.12-1.0.2.jar
DRIVER_IVY_DIR="${SPARK_DRIVER_IVY_DIR:-/tmp/.ivy2}"

# glibc gives each thread group its own malloc arena; Spark and Hudi start hundreds of threads,
# so a driver JVM grew 700 MB past its heap. Two arenas keep driver and executors close to it.
export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"

exec "${lock[@]}" "${SPARK_HOME:-/opt/spark}/bin/spark-submit" \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy="$DRIVER_IVY_DIR" \
  --conf spark.driver.extraClassPath="$DRIVER_IVY_DIR/jars/$HUDI_BUNDLE_NAME" \
  --conf spark.executor.extraClassPath="/tmp/.ivy2/jars/$HUDI_BUNDLE_NAME" \
  --conf spark.cores.max="${SPARK_CORES_MAX:-1}" \
  --conf spark.executorEnv.MALLOC_ARENA_MAX="$MALLOC_ARENA_MAX" \
  --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-768m}" \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-768m}" \
  "/opt/tracelake/spark/jobs/${JOB}.py" "$@"
