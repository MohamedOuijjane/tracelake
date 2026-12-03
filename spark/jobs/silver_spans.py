"""Silver spans: Bronze OTLP JSON -> one row per span -> Hudi MoR upsert.

Run: bash /opt/tracelake/spark/submit.sh silver_spans --date 2026-11-09
     bash /opt/tracelake/spark/submit.sh silver_spans --since-minutes 10

--since-minutes reads only the Bronze messages written in the last N minutes (pruned by the
date and hour partitions). Runs can overlap: the Hudi upsert keeps one row per span.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark

ATTR = T.StructType(
    [
        T.StructField("key", T.StringType()),
        T.StructField(
            "value",
            T.StructType(
                [
                    T.StructField("stringValue", T.StringType()),
                    T.StructField("intValue", T.StringType()),
                    T.StructField("doubleValue", T.DoubleType()),
                    T.StructField("boolValue", T.BooleanType()),
                ]
            ),
        ),
    ]
)

SPAN = T.StructType(
    [
        T.StructField("traceId", T.StringType()),
        T.StructField("spanId", T.StringType()),
        T.StructField("parentSpanId", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("kind", T.IntegerType()),
        T.StructField("startTimeUnixNano", T.StringType()),
        T.StructField("endTimeUnixNano", T.StringType()),
        T.StructField("attributes", T.ArrayType(ATTR)),
        T.StructField("status", T.StructType([T.StructField("code", T.IntegerType())])),
    ]
)

OTLP_TRACES = T.StructType(
    [
        T.StructField(
            "resourceSpans",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField(
                            "resource",
                            T.StructType([T.StructField("attributes", T.ArrayType(ATTR))]),
                        ),
                        T.StructField(
                            "scopeSpans",
                            T.ArrayType(T.StructType([T.StructField("spans", T.ArrayType(SPAN))])),
                        ),
                    ]
                )
            ),
        )
    ]
)

STATUS_NAMES = {0: "UNSET", 1: "OK", 2: "ERROR"}
# OTLP span kinds kept by the contract. 0, 1, 4 and 5 become INTERNAL.
KIND_NAMES = {2: "SERVER", 3: "CLIENT"}
KNOWN_SERVICES = frozenset({"gateway", "orders", "restaurants", "payments", "delivery"})
QUARANTINE_PATH = "s3a://silver/quarantine/spans"

HUDI_OPTIONS = {
    "hoodie.table.name": "spans",
    "hoodie.datasource.write.table.type": "MERGE_ON_READ",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.recordkey.field": "trace_id,span_id",
    "hoodie.datasource.write.precombine.field": "end_ts",
    "hoodie.datasource.write.partitionpath.field": "date",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
    "hoodie.datasource.write.hive_style_partitioning": "true",
    # Compaction runs from Airflow (hudi_maintenance DAG), not inline.
    "hoodie.compact.inline": "false",
}


def attr_value_expr(a: F.Column) -> F.Column:
    """OTLP AnyValue -> string."""
    v = a.value
    return F.coalesce(
        v.stringValue, v.intValue, v.doubleValue.cast("string"), v.boolValue.cast("string")
    )


def status_name(code: F.Column) -> F.Column:
    """OTLP status code (0, 1, 2) -> contract enum name."""
    expr = F.lit("UNSET")
    for value, name in STATUS_NAMES.items():
        expr = F.when(code == value, name).otherwise(expr)
    return expr


def kind_name(kind: F.Column) -> F.Column:
    """OTLP span kind (int) -> contract enum name."""
    expr = F.lit("INTERNAL")
    for value, name in KIND_NAMES.items():
        expr = F.when(kind == value, name).otherwise(expr)
    return expr


def flatten_spans(bronze: DataFrame) -> DataFrame:
    """Bronze rows with OTLP JSON payloads -> one Silver row per span."""
    ingest_ts = (
        F.col("ingested_at") if "ingested_at" in bronze.columns else F.lit(None).cast("timestamp")
    )
    parsed = bronze.select(
        F.from_json("payload", OTLP_TRACES).alias("otlp"), ingest_ts.alias("ingest_ts")
    )
    rs = parsed.select(F.explode("otlp.resourceSpans").alias("rs"), "ingest_ts")
    rs = rs.withColumn(
        "service",
        F.expr("filter(rs.resource.attributes, a -> a.key = 'service.name')[0].value.stringValue"),
    )
    spans = rs.select("service", "ingest_ts", F.explode("rs.scopeSpans").alias("ss")).select(
        "service", "ingest_ts", F.explode("ss.spans").alias("s")
    )
    start_ns = F.col("s.startTimeUnixNano").cast("decimal(20,0)")
    end_ns = F.col("s.endTimeUnixNano").cast("decimal(20,0)")
    flattened = spans.select(
        F.col("s.traceId").alias("trace_id"),
        F.col("s.spanId").alias("span_id"),
        F.when(F.col("s.parentSpanId") == "", None)
        .otherwise(F.col("s.parentSpanId"))
        .alias("parent_span_id"),
        F.coalesce("service", F.lit("unknown")).alias("service"),
        F.col("s.name").alias("operation"),
        kind_name(F.col("s.kind")).alias("kind"),
        F.timestamp_micros((start_ns / 1000).cast("long")).alias("start_ts"),
        F.timestamp_micros((end_ns / 1000).cast("long")).alias("end_ts"),
        ((end_ns - start_ns) / 1e6).cast("double").alias("duration_ms"),
        status_name(F.col("s.status.code")).alias("status_code"),
        F.map_from_entries(
            F.transform("s.attributes", lambda a: F.struct(a.key, attr_value_expr(a)))
        ).alias("attributes"),
        F.col("ingest_ts"),
    )
    return flattened.withColumn(
        "http_status",
        F.coalesce(
            F.col("attributes").getItem("http.status_code"),
            F.col("attributes").getItem("http.response.status_code"),
        ).cast("int"),
    ).withColumn("date", F.date_format("start_ts", "yyyy-MM-dd"))


def split_valid(spans: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split spans by required keys, non-negative duration, and known service."""
    has_trace_id = F.length(F.trim("trace_id")) > 0
    has_span_id = F.length(F.trim("span_id")) > 0
    has_valid_duration = F.col("duration_ms") >= 0
    has_known_service = F.col("service").isin(*sorted(KNOWN_SERVICES))
    valid_condition = F.coalesce(
        has_trace_id & has_span_id & has_valid_duration & has_known_service, F.lit(False)
    )
    return spans.where(valid_condition), spans.where(~valid_condition)


def deduplicate_spans(spans: DataFrame) -> DataFrame:
    """Keep one row per Hudi record key within a batch."""
    return spans.dropDuplicates(["trace_id", "span_id"])


def bronze_since(bronze: DataFrame, since: datetime) -> DataFrame:
    """Bronze rows written by Kafka at or after since (UTC), reading only the partitions needed."""
    since = since.astimezone(timezone.utc)
    day = F.lit(since.strftime("%Y-%m-%d")).cast("date")
    partition = F.col("date").cast("date")
    recent = (partition > day) | ((partition == day) & (F.col("hour").cast("int") >= since.hour))
    return bronze.where(recent).where(F.col("kafka_ts") >= F.lit(since.replace(tzinfo=None)))


def run(
    spark: SparkSession,
    bronze_path: str = "s3a://bronze/otel_traces",
    output: str = "s3a://silver/spans",
    quarantine_path: str = QUARANTINE_PATH,
    date: str | None = None,
    since: datetime | None = None,
    hive_metastore_uri: str | None = None,
) -> None:
    """Bronze -> Silver spans (Hudi upsert) and quarantine (Parquet).

    With hive_metastore_uri, the table is written as Hudi table version 6 and registered in
    Hive (read optimized) so Trino can query it.
    """
    bronze = spark.read.parquet(bronze_path)
    if date:
        bronze = bronze.where(F.col("date") == date)
    if since:
        bronze = bronze_since(bronze, since)
    # Check the table format and the metastore first: a refused run must write nothing.
    table_options = trino_table_options(spark, output, hive_metastore_uri)
    sync_options = hive_sync_options(
        hive_metastore_uri, "silver", HUDI_OPTIONS["hoodie.table.name"], read_optimized=True
    )
    spans = flatten_spans(bronze).cache()
    try:
        valid, quarantine = split_valid(spans)
        # TODO: also publish quarantined rows to the otel.traces.dlq topic.
        quarantine.write.mode("append").parquet(quarantine_path)
        deduplicate_spans(valid).write.format("hudi").options(
            **HUDI_OPTIONS, **table_options, **sync_options
        ).mode("append").save(output)
    finally:
        spans.unpersist()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bronze", default="s3a://bronze/otel_traces")
    p.add_argument("--output", default="s3a://silver/spans")
    p.add_argument("--quarantine", default=QUARANTINE_PATH)
    p.add_argument("--date", help="Process one Bronze date partition (yyyy-MM-dd)")
    p.add_argument("--since-minutes", type=int, help="Process only the last N minutes of Bronze")
    p.add_argument("--hive-metastore-uri", help="Register the output table in Hive over Thrift")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    since = None
    if args.since_minutes:
        since = datetime.now(timezone.utc) - timedelta(minutes=args.since_minutes)
    run(
        get_spark("silver_spans"),
        args.bronze,
        args.output,
        args.quarantine,
        args.date,
        since,
        args.hive_metastore_uri,
    )


if __name__ == "__main__":
    main()
