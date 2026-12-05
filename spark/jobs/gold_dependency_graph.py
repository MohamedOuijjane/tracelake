"""Aggregate Silver service calls into a daily directed dependency graph."""

import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark
from jobs.gold_red_metrics import HUDI_OPTIONS as GOLD_HUDI_OPTIONS

OUTPUT_PATH = "s3a://gold/dependency_graph"
HUDI_OPTIONS = {
    **GOLD_HUDI_OPTIONS,
    "hoodie.table.name": "dependency_graph",
    "hoodie.datasource.write.recordkey.field": "date,caller,callee",
}


def aggregate(calls: DataFrame) -> DataFrame:
    return (
        calls.groupBy("date", "caller", "callee")
        .agg(
            F.count("*").alias("call_count"),
            F.avg(F.col("is_error").cast("double")).alias("error_rate"),
            F.percentile_approx("duration_ms", 0.95).alias("p95_ms"),
        )
        .withColumn("computed_at", F.current_timestamp())
    )


def run(calls: DataFrame, output: str, hive_metastore_uri: str | None = None) -> None:
    table_options = trino_table_options(calls.sparkSession, output, hive_metastore_uri)
    sync_options = hive_sync_options(hive_metastore_uri, "gold", "dependency_graph")
    aggregate(calls).write.format("hudi").options(
        **HUDI_OPTIONS, **table_options, **sync_options
    ).mode("append").save(output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--calls", default="s3a://silver/service_calls")
    parser.add_argument("--output", default=OUTPUT_PATH)
    parser.add_argument("--date", help="Recompute one complete UTC day (yyyy-MM-dd)")
    parser.add_argument("--hive-metastore-uri", help="Register the Gold table in Hive over Thrift")
    args = parser.parse_args()
    spark = get_spark("gold_dependency_graph")
    calls = spark.read.format("hudi").load(args.calls)
    if args.date:
        calls = calls.where(F.col("date") == args.date)
    run(calls, args.output, args.hive_metastore_uri)


if __name__ == "__main__":
    main()
