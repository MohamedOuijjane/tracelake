"""Run Silver, Gold, anomaly detection and root cause every minute in one Spark session.

Each step only reprocesses the last --since-minutes minutes, and one long-lived session avoids
starting a new Spark application (about 40 seconds) per job, so the chain keeps up with live
traffic while the Bronze stream runs beside it.

Each cycle publishes the anomaly alerts to Kafka and appends the root cause result as one JSON
line to --detections, the input of evaluate_incidents.py.

Run: bash /opt/tracelake/spark/submit.sh pipeline_loop --detections /tmp/detections.jsonl
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from common.spark_session import get_spark
from jobs import anomaly_detection, gold_red_metrics, root_cause, silver_service_calls, silver_spans


def cycle(spark: SparkSession, args: argparse.Namespace) -> dict:
    """One pass over the chain. Returns the root cause result with step timings."""
    now = datetime.now(timezone.utc)
    since = now - timedelta(minutes=args.since_minutes)
    timings = {}

    def step(name, fn, *a):
        t = time.monotonic()
        out = fn(*a)
        timings[name] = round(time.monotonic() - t, 1)
        return out

    step(
        "silver_spans",
        silver_spans.run,
        spark,
        args.bronze,
        args.spans,
        args.quarantine,
        None,
        since,
        args.hive_metastore_uri,
    )
    step(
        "service_calls",
        silver_service_calls.run,
        spark,
        args.spans,
        args.calls,
        None,
        since,
        args.hive_metastore_uri,
    )
    step(
        "gold",
        gold_red_metrics.run,
        spark,
        args.spans,
        args.red,
        None,
        since,
        args.hive_metastore_uri,
    )

    def detect_and_publish():
        red = spark.read.format("hudi").load(args.red)
        alerts = anomaly_detection.detect(
            red, args.model_path, args.train_days, args.k, args.threshold, args.z_threshold, now
        )
        return anomaly_detection.publish(alerts, args.bootstrap, args.alerts_topic)

    published = step("anomaly_detection", detect_and_publish)
    calls = spark.read.format("hudi").load(args.calls)
    result = step("root_cause", root_cause.run, calls, None, 1, 15, 3, 500.0, 0.2, now)
    return {
        **result,
        "alerts_published": published,
        "cycle_started_at": now.isoformat(),
        "timings_s": timings,
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--every", type=int, default=60, help="Seconds between cycle starts")
    p.add_argument("--cycles", type=int, default=0, help="Stop after N cycles; 0 runs forever")
    p.add_argument("--since-minutes", type=int, default=5)
    p.add_argument("--detections", default="/tmp/detections.jsonl")
    p.add_argument("--bronze", default="s3a://bronze/otel_traces")
    p.add_argument("--spans", default="s3a://silver/spans")
    p.add_argument("--quarantine", default=silver_spans.QUARANTINE_PATH)
    p.add_argument("--calls", default="s3a://silver/service_calls")
    p.add_argument("--red", default="s3a://gold/red_metrics")
    p.add_argument("--model-path", default="s3a://gold/models/red_kmeans")
    p.add_argument("--train-days", type=int, default=7)
    p.add_argument("--k", type=int, default=4)
    p.add_argument("--threshold", type=float, default=3.0)
    p.add_argument("--z-threshold", type=float, default=3.0)
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--alerts-topic", default="alerts")
    p.add_argument(
        "--hive-metastore-uri",
        help="Register Silver and Gold in Hive over Thrift (thrift://lakehouse-metastore:9083)",
    )
    args = p.parse_args()

    spark = get_spark("pipeline_loop")
    spark.sparkContext.setLogLevel("ERROR")
    done = 0
    while args.cycles == 0 or done < args.cycles:
        started = time.monotonic()
        done += 1
        try:
            result = cycle(spark, args)
        except Exception as error:  # keep the loop alive, the next cycle retries
            print(f"cycle {done} failed: {error!r}"[:2000], flush=True)
        else:
            line = json.dumps(result, default=str)
            print(line, flush=True)
            with open(args.detections, "a", encoding="utf-8") as out:
                out.write(line + "\n")
        time.sleep(max(0.0, args.every - (time.monotonic() - started)))
    spark.stop()


if __name__ == "__main__":
    main()
