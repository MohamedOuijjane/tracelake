"""Pair cross-service CLIENT and SERVER spans to build call graph edges.

Run: bash /opt/tracelake/spark/submit.sh silver_service_calls --date 2026-11-09
     bash /opt/tracelake/spark/submit.sh silver_service_calls --since-minutes 10
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark
from jobs.silver_spans import HUDI_OPTIONS as SPAN_HUDI_OPTIONS

HUDI_OPTIONS = {
    **SPAN_HUDI_OPTIONS,
    "hoodie.table.name": "service_calls",
}
# A CLIENT span starts before the SERVER span it calls, and requests last seconds at most.
CLIENT_LEAD = timedelta(minutes=5)


def service_calls(
    spans: DataFrame, date: str | None = None, since: datetime | None = None
) -> DataFrame:
    """Use server spans to identify the callee and client spans to measure latency.

    since keeps the calls whose SERVER span starts at or after it (UTC).
    """
    clients = spans.where(F.col("kind") == "CLIENT")
    servers = spans.where(F.col("kind") == "SERVER")
    if date:
        servers = servers.where(F.col("date") == date)
    if since:
        since = since.astimezone(timezone.utc).replace(tzinfo=None)
        servers = servers.where(F.col("start_ts") >= F.lit(since))
        clients = clients.where(F.col("start_ts") >= F.lit(since - CLIENT_LEAD))
    clients = clients.alias("client")
    servers = servers.alias("server")
    return clients.join(
        servers,
        (F.col("client.trace_id") == F.col("server.trace_id"))
        & (F.col("client.span_id") == F.col("server.parent_span_id"))
        & (F.col("client.service") != F.col("server.service")),
    ).select(
        F.col("server.trace_id").alias("trace_id"),
        F.col("server.span_id").alias("span_id"),
        F.col("client.service").alias("caller"),
        F.col("server.service").alias("callee"),
        F.col("server.operation").alias("operation"),
        F.col("server.start_ts").alias("start_ts"),
        F.col("server.end_ts").alias("end_ts"),
        F.col("client.duration_ms").alias("duration_ms"),
        F.col("server.duration_ms").alias("server_duration_ms"),
        (F.col("client.duration_ms") - F.col("server.duration_ms")).alias("overhead_ms"),
        (F.col("server.status_code") == "ERROR").alias("is_error"),
        F.col("server.date").alias("date"),
    )


def recent_partitions(df: DataFrame, since: datetime) -> DataFrame:
    """Keep the date partitions that can hold rows at or after since, minus the client lead."""
    first_day = (since.astimezone(timezone.utc) - CLIENT_LEAD).strftime("%Y-%m-%d")
    return df.where(F.col("date") >= first_day)


def run(
    spark: SparkSession,
    spans_path: str = "s3a://silver/spans",
    output: str = "s3a://silver/service_calls",
    date: str | None = None,
    since: datetime | None = None,
    hive_metastore_uri: str | None = None,
) -> None:
    """Silver spans -> service calls (Hudi upsert), registered in Hive with hive_metastore_uri."""
    spans = spark.read.format("hudi").load(spans_path)
    if since:
        spans = recent_partitions(spans, since)
    table_options = trino_table_options(spark, output, hive_metastore_uri)
    sync_options = hive_sync_options(
        hive_metastore_uri, "silver", HUDI_OPTIONS["hoodie.table.name"], read_optimized=True
    )
    service_calls(spans, date, since).write.format("hudi").options(
        **HUDI_OPTIONS, **table_options, **sync_options
    ).mode("append").save(output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spans", default="s3a://silver/spans")
    parser.add_argument("--output", default="s3a://silver/service_calls")
    parser.add_argument("--date", help="Process calls whose SERVER span starts on this UTC date")
    parser.add_argument("--since-minutes", type=int, help="Process only the last N minutes")
    parser.add_argument("--hive-metastore-uri", help="Register the output in Hive over Thrift")
    args = parser.parse_args()
    since = None
    if args.since_minutes:
        since = datetime.now(timezone.utc) - timedelta(minutes=args.since_minutes)
    run(
        get_spark("silver_service_calls"),
        args.spans,
        args.output,
        args.date,
        since,
        args.hive_metastore_uri,
    )


if __name__ == "__main__":
    main()
