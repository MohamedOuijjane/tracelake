"""Check each lakehouse stage straight from MinIO and Kafka, without Trino.

Reads Bronze, Silver spans, Silver service calls, Gold RED metrics and the alerts topic,
and prints one JSON object per stage with the checks the stage must pass. Read only.

Run: bash /opt/tracelake/spark/submit.sh check_stages --date 2026-12-02 [--stage silver]
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.spark_session import get_spark

STAGES = ("bronze", "silver", "service_calls", "gold", "alerts")


def silver_checks(spans: DataFrame) -> dict:
    """Row count, duplicate record keys, and counts per kind and per service."""
    total = spans.count()
    keys = spans.select("trace_id", "span_id").distinct().count()
    return {
        "rows": total,
        "duplicate_keys": total - keys,
        "null_kind": spans.where(F.col("kind").isNull()).count(),
        "kinds": _counts(spans, "kind"),
        "services": _counts(spans, "service"),
    }


def gold_checks(red: DataFrame, spans: DataFrame | None = None) -> dict:
    """One row per (service, minute), and request counts equal to the SERVER span counts."""
    total = red.count()
    result = {
        "rows": total,
        "duplicate_service_minute": total - red.select("service", "minute").distinct().count(),
        "services": _counts(red, "service"),
        "latest": [
            {
                "service": r.service,
                "minute": r.minute.isoformat(),
                "request_count": r.request_count,
                "error_count": r.error_count,
                "p95_ms": round(r.p95_ms, 1),
            }
            for r in red.orderBy(F.col("minute").desc(), "service").limit(5).collect()
        ],
    }
    if spans is not None:
        # Compare only fully written minutes: the last minutes may still be filling.
        server = (
            spans.where(F.col("kind") == "SERVER")
            .groupBy("service", F.date_trunc("minute", "start_ts").alias("minute"))
            .agg(F.count("*").alias("server_spans"))
        )
        joined = red.join(server, ["service", "minute"], "full_outer")
        result["minutes_not_matching_server_spans"] = joined.where(
            ~F.col("request_count").eqNullSafe(F.col("server_spans"))
        ).count()
    return result


def _counts(df: DataFrame, column: str) -> dict:
    return {str(r[column]): r["count"] for r in df.groupBy(column).count().collect()}


def _load_hudi(spark: SparkSession, path: str, date: str | None) -> DataFrame:
    df = spark.read.format("hudi").load(path)
    return df.where(F.col("date") == date) if date else df


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", help="Check one date partition (yyyy-MM-dd); default all")
    p.add_argument("--stage", choices=STAGES, action="append", help="Repeat; default all")
    p.add_argument("--bronze", default="s3a://bronze/otel_traces")
    p.add_argument("--spans", default="s3a://silver/spans")
    p.add_argument("--quarantine", default="s3a://silver/quarantine/spans")
    p.add_argument("--calls", default="s3a://silver/service_calls")
    p.add_argument("--red", default="s3a://gold/red_metrics")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--alerts-topic", default="alerts")
    args = p.parse_args()
    stages = args.stage or list(STAGES)

    spark = get_spark("check_stages")
    spark.sparkContext.setLogLevel("ERROR")
    report: dict = {"checked_at": datetime.now(timezone.utc).isoformat()}
    spans = None
    if "bronze" in stages:
        bronze = spark.read.parquet(args.bronze)
        if args.date:
            bronze = bronze.where(F.col("date") == args.date)
        report["bronze"] = {
            "rows": bronze.count(),
            "rows_per_hour": _counts(bronze, "hour"),
            "latest_kafka_ts": str(bronze.agg(F.max("kafka_ts")).first()[0]),
        }
    if "silver" in stages or "gold" in stages:
        spans = _load_hudi(spark, args.spans, args.date)
    if "silver" in stages and spans is not None:
        report["silver"] = silver_checks(spans)
        quarantine = spark.read.parquet(args.quarantine)
        report["silver"]["quarantine_rows"] = quarantine.count()
    if "service_calls" in stages:
        calls = _load_hudi(spark, args.calls, args.date)
        report["service_calls"] = {
            "rows": calls.count(),
            "edges": {
                f"{r.caller}->{r.callee}": r["count"]
                for r in calls.groupBy("caller", "callee").count().collect()
            },
        }
    if "gold" in stages:
        report["gold"] = gold_checks(_load_hudi(spark, args.red, args.date), spans)
    if "alerts" in stages:
        alerts = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.alerts_topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        report["alerts"] = {
            "messages": alerts.count(),
            "latest": [
                json.loads(r.value)
                for r in alerts.orderBy(F.col("timestamp").desc())
                .limit(5)
                .select(F.col("value").cast("string").alias("value"))
                .collect()
            ],
        }
    print(json.dumps(report, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
