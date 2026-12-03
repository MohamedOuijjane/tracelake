"""Pair cross-service CLIENT and SERVER spans to build call graph edges."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark
from jobs.silver_spans import HUDI_OPTIONS as SPAN_HUDI_OPTIONS

HUDI_OPTIONS = {
    **SPAN_HUDI_OPTIONS,
    "hoodie.table.name": "service_calls",
}


def service_calls(spans: DataFrame, date: str | None = None) -> DataFrame:
    """Use server spans to identify the callee and client spans to measure latency."""
    clients = spans.where(F.col("kind") == "CLIENT").alias("client")
    servers = spans.where(F.col("kind") == "SERVER")
    if date:
        servers = servers.where(F.col("date") == date)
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spans", default="s3a://silver/spans")
    parser.add_argument("--output", default="s3a://silver/service_calls")
    parser.add_argument("--date", help="Process calls whose SERVER span starts on this UTC date")
    parser.add_argument("--hive-metastore-uri", help="Register the output in Hive over Thrift")
    args = parser.parse_args()

    spark = get_spark("silver_service_calls")
    spans = spark.read.format("hudi").load(args.spans)
    table_options = trino_table_options(spark, args.output, args.hive_metastore_uri)
    sync_options = hive_sync_options(
        args.hive_metastore_uri, "silver", HUDI_OPTIONS["hoodie.table.name"], read_optimized=True
    )
    service_calls(spans, args.date).write.format("hudi").options(
        **HUDI_OPTIONS, **table_options, **sync_options
    ).mode(
        "append"
    ).save(args.output)


if __name__ == "__main__":
    main()
