"""Bronze ingest: Kafka otel.traces -> Parquet on MinIO, partitioned by date and hour.

The payload is kept as the raw OTLP JSON string. Parsing happens in Silver, so Bronze can
always be replayed.

Messages that are not an OTLP JSON object with a resourceSpans array go to the dead letter
topic otel.traces.dlq instead, with the reason and their source position (format in
kafka/README.md). The Parquet sink and the DLQ sink are two queries with their own checkpoints.

Run: bash /opt/tracelake/spark/submit.sh bronze_ingest
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.spark_session import get_spark


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--topic", default="otel.traces")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--output", default="s3a://bronze/otel_traces")
    p.add_argument("--checkpoint", default="s3a://checkpoints/bronze_otel_traces")
    p.add_argument("--dlq-topic", default="otel.traces.dlq")
    p.add_argument("--dlq-checkpoint", default="s3a://checkpoints/bronze_otel_traces_dlq")
    p.add_argument("--trigger", default="30 seconds")
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--max-offsets", default="50000", help="maxOffsetsPerTrigger")
    return p.parse_args()


# Only the top level is checked here. The spans themselves are validated in Silver.
OTLP_ENVELOPE = T.StructType([T.StructField("resourceSpans", T.ArrayType(T.StringType()))])


def parse_error(payload: Column) -> Column:
    """Why a Kafka value cannot be parsed as OTLP JSON traces, or null when it can."""
    return (
        F.when(payload.isNull() | (F.trim(payload) == ""), "empty message")
        .when(F.get_json_object(payload, "$").isNull(), "not valid JSON")
        .when(
            F.from_json(payload, OTLP_ENVELOPE).getField("resourceSpans").isNull(),
            "no resourceSpans array",
        )
    )


def _with_parse_error(raw: DataFrame) -> DataFrame:
    payload = F.col("value").cast("string")
    return raw.withColumn("parse_error", parse_error(payload))


def to_dlq(raw: DataFrame) -> DataFrame:
    """Unparsable Kafka rows -> (key, value) records for the dead letter topic."""
    rejected = _with_parse_error(raw).where(F.col("parse_error").isNotNull())
    envelope = F.struct(
        F.col("value").cast("string").alias("value"),
        F.col("parse_error").alias("error"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("timestamp"),
    )
    return rejected.select(
        F.col("key"), F.to_json(envelope, {"ignoreNullFields": "false"}).alias("value")
    )


def to_bronze(raw: DataFrame) -> DataFrame:
    """Parsable Kafka rows -> Bronze rows. Kept separate so it can be unit tested."""
    return (
        _with_parse_error(raw)
        .where(F.col("parse_error").isNull())
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
            F.current_timestamp().alias("ingested_at"),
            F.date_format("timestamp", "yyyy-MM-dd").alias("date"),
            F.date_format("timestamp", "HH").alias("hour"),
        )
    )


def main() -> None:
    args = parse_args()
    spark = get_spark("bronze_ingest", with_hudi=False)
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    (
        to_bronze(raw)
        .writeStream.format("parquet")
        .option("path", args.output)
        .option("checkpointLocation", args.checkpoint)
        .partitionBy("date", "hour")
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .queryName("bronze_otel_traces")
        .start()
    )
    (
        to_dlq(raw)
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("topic", args.dlq_topic)
        .option("checkpointLocation", args.dlq_checkpoint)
        .outputMode("append")
        .trigger(processingTime=args.trigger)
        .queryName("bronze_otel_traces_dlq")
        .start()
    )
    # Stop the job if either query fails, so a broken sink is not hidden.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
