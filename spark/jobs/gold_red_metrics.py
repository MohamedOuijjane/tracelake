"""Gold RED metrics: rate, error rate and p50/p95/p99 latency per service per minute.

Run: bash /opt/tracelake/spark/submit.sh gold_red_metrics --date 2026-11-09
     bash /opt/tracelake/spark/submit.sh gold_red_metrics --since-minutes 10

--since-minutes recomputes only the minutes from N minutes ago, rounded down to a whole minute
so no minute is rebuilt from part of its spans. The upsert replaces those rows.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark

SPAN_KIND_SERVER = "SERVER"

HUDI_OPTIONS = {
    "hoodie.table.name": "red_metrics",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.recordkey.field": "service,minute",
    "hoodie.datasource.write.precombine.field": "computed_at",
    "hoodie.datasource.write.partitionpath.field": "date",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "hoodie.datasource.write.hive_style_partitioning": "true",
}


def red_metrics(spans: DataFrame) -> DataFrame:
    """Server spans -> one row per (service, minute)."""
    server = spans.where(F.col("kind") == SPAN_KIND_SERVER)
    agg = server.groupBy("service", F.window("start_ts", "1 minute").alias("w")).agg(
        F.count("*").alias("request_count"),
        F.sum(F.when(F.col("status_code") == "ERROR", 1).otherwise(0)).alias("error_count"),
        F.percentile_approx("duration_ms", [0.5, 0.95, 0.99], 1000).alias("pct"),
    )
    return agg.select(
        "service",
        F.col("w.start").alias("minute"),
        "request_count",
        (F.col("request_count") / 60.0).alias("request_rate"),
        "error_count",
        (F.col("error_count") / F.col("request_count")).alias("error_rate"),
        F.col("pct")[0].alias("p50_ms"),
        F.col("pct")[1].alias("p95_ms"),
        F.col("pct")[2].alias("p99_ms"),
        F.current_timestamp().alias("computed_at"),
        F.date_format("w.start", "yyyy-MM-dd").alias("date"),
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--spans", default="s3a://silver/spans")
    p.add_argument("--output", default="s3a://gold/red_metrics")
    p.add_argument("--date", help="Recompute one day (yyyy-MM-dd)")
    p.add_argument("--since-minutes", type=int, help="Recompute only the last N minutes")
    p.add_argument("--hive-metastore-uri", help="Register the output table in Hive over Thrift")
    return p.parse_args()


def spans_since(spans: DataFrame, since: datetime) -> DataFrame:
    """Spans starting at or after since, rounded down to the minute (UTC)."""
    since = since.astimezone(timezone.utc).replace(second=0, microsecond=0, tzinfo=None)
    recent = spans.where(F.col("date") >= since.strftime("%Y-%m-%d"))
    return recent.where(F.col("start_ts") >= F.lit(since))


def run(
    spark: SparkSession,
    spans_path: str = "s3a://silver/spans",
    output: str = "s3a://gold/red_metrics",
    date: str | None = None,
    since: datetime | None = None,
    hive_metastore_uri: str | None = None,
) -> None:
    """Silver spans -> Gold RED metrics (Hudi upsert), registered in Hive with a metastore URI."""
    spans = spark.read.format("hudi").load(spans_path)
    if date:
        spans = spans.where(F.col("date") == date)
    if since:
        spans = spans_since(spans, since)
    table_options = trino_table_options(spark, output, hive_metastore_uri)
    sync_options = hive_sync_options(hive_metastore_uri, "gold", HUDI_OPTIONS["hoodie.table.name"])
    red_metrics(spans).write.format("hudi").options(
        **HUDI_OPTIONS, **table_options, **sync_options
    ).mode("append").save(output)
    # TODO: gold.slo and gold.dependency_graph jobs build on this output.


def main() -> None:
    args = parse_args()
    since = None
    if args.since_minutes:
        since = datetime.now(timezone.utc) - timedelta(minutes=args.since_minutes)
    run(
        get_spark("gold_red_metrics"),
        args.spans,
        args.output,
        args.date,
        since,
        args.hive_metastore_uri,
    )


if __name__ == "__main__":
    main()
