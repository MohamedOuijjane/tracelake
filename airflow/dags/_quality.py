"""Read Spark's committed Bronze files and offsets without taking another worker core."""

from __future__ import annotations

import json
import os
import re
import statistics
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote, urlsplit

from _common import minio_client, query_trino

from airflow.exceptions import AirflowFailException

CHECKPOINT = "bronze_otel_traces"
TOPIC = "otel.traces"
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def object_keys(client, bucket, prefix):
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        for item in page.get("Contents", []):
            yield item["Key"]


def committed_files(client):
    """Replay the newest Spark file-sink snapshot and its subsequent deltas."""
    logs = {}
    for key in object_keys(client, "bronze", "otel_traces/_spark_metadata/"):
        name = key.rsplit("/", 1)[-1]
        if re.fullmatch(r"\d+(?:\.compact)?", name):
            logs[int(name.split(".")[0])] = key
    latest = max((i for i, key in logs.items() if key.endswith(".compact")), default=0)
    files = {}
    for batch in range(latest, max(logs, default=-1) + 1):
        body = client.get_object(Bucket="bronze", Key=logs[batch])["Body"]
        for line in body.iter_lines():
            if line == b"v1":
                continue
            entry = json.loads(line)
            path = unquote(urlsplit(entry["path"]).path.lstrip("/"))
            if entry["action"] == "delete":
                files.pop(path, None)
            elif path.endswith(".parquet"):
                files[path] = datetime.fromtimestamp(entry["modificationTime"] / 1000, timezone.utc)
    if not files:
        raise AirflowFailException("No committed Bronze Parquet files")
    return files


def bronze_freshness():
    latest = max(committed_files(minio_client()).values())
    if datetime.now(timezone.utc) - latest >= timedelta(minutes=15):
        raise AirflowFailException(f"Last Bronze commit is stale: {latest.isoformat()}")
    return latest.isoformat()


def bronze_volume():
    """Compare the last 60 minutes with the same period on the previous seven days."""
    import pyarrow.parquet as parquet
    from pyarrow.fs import S3FileSystem

    from airflow.hooks.base import BaseHook

    connection = BaseHook.get_connection("tracelake_minio")
    endpoint = urlsplit(connection.extra_dejson["endpoint_url"])
    filesystem = S3FileSystem(
        access_key=connection.login,
        secret_key=connection.password,
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region=connection.extra_dejson["region_name"],
    )
    now = datetime.now(timezone.utc)
    counts = [0] * 8
    for path, modified in committed_files(minio_client()).items():
        age = now - modified
        if 0 <= age.days <= 7 and age.seconds < 3600:
            metadata = parquet.read_metadata(f"bronze/{path}", filesystem=filesystem)
            counts[age.days] += metadata.num_rows
    return validate_volume(counts[0], counts[1:])


def validate_volume(current, previous):
    # A VM switched off overnight has no samples for those days.
    history = [count for count in previous if count]
    if not current:
        raise AirflowFailException("No Bronze rows in the last hour")
    if len(history) >= 2:
        mean = statistics.mean(history)
        deviation = statistics.stdev(history)
        if abs(current - mean) > 3 * deviation:
            raise AirflowFailException(f"Bronze rows {current} outside {mean} +/- {3 * deviation}")
    return {"rows": current, "history_days": len(history), "baseline_ready": len(history) >= 2}


def silver_keys_unique():
    duplicates = query_trino("""
        SELECT trace_id, span_id, COUNT(*) FROM hudi.silver.spans
        GROUP BY trace_id, span_id HAVING COUNT(*) > 1 LIMIT 1
    """)
    if duplicates:
        raise AirflowFailException(f"Duplicate Silver span (trace, span, count): {duplicates[0]}")
    return {"duplicates": 0}


def silver_required_fields():
    total, invalid = query_trino("""
        SELECT COUNT(*), COUNT_IF(
            NULLIF(TRIM(trace_id), '') IS NULL OR NULLIF(TRIM(span_id), '') IS NULL
            OR NULLIF(TRIM(service), '') IS NULL OR start_ts IS NULL
        ) FROM hudi.silver.spans
    """)[0]
    if not total or invalid:
        raise AirflowFailException(f"Silver rows: {total}, invalid required fields: {invalid}")
    return {"rows": total, "invalid": invalid}


def pending_logs(keys):
    """Ignore retained logs superseded by a newer base file in the same Hudi file group."""
    bases = {}
    logs = []
    for key in keys:
        partition, name = key.rsplit("/", 1)
        base = re.fullmatch(r"([^_]+)_[^_]+_(\d+)\.parquet", name)
        log = re.match(r"\.([^_]+)_(\d+)\.log\.", name)
        if base:
            group = (partition, base[1])
            bases[group] = max(bases.get(group, ""), base[2])
        elif log:
            logs.append(((partition, log[1]), log[2]))
    return sum(instant >= bases.get(group, "") for group, instant in logs)


def silver_compaction_lag():
    threshold = int(os.getenv("SILVER_LOG_LIMIT", "100"))
    count = pending_logs(object_keys(minio_client(), "silver", "spans/date="))
    if count >= threshold:
        raise AirflowFailException(f"{count} outstanding Silver log files (limit {threshold})")
    return {"pending_logs": count}


def gold_completeness():
    # Compare only minutes with real server traffic, allowing the live pipeline to catch up.
    total, missing = query_trino("""
        WITH bounds AS (
            SELECT date_trunc('minute', localtimestamp) - INTERVAL '5' MINUTE AS cutoff
        ), expected AS (
            SELECT DISTINCT service, date_trunc('minute', start_ts) AS minute
            FROM hudi.silver.spans CROSS JOIN bounds
            WHERE kind = 'SERVER' AND start_ts >= cutoff - INTERVAL '1' HOUR AND start_ts < cutoff
        )
        SELECT COUNT(*), COUNT_IF(g.request_count IS NULL OR g.request_count <= 0)
        FROM expected e LEFT JOIN hudi.gold.red_metrics g
          ON e.service = g.service AND e.minute = g.minute
    """)[0]
    if not total or missing:
        raise AirflowFailException(f"Expected service-minutes: {total}, missing RED: {missing}")
    return {"expected": total, "missing": missing}


def committed_offsets(client):
    """Spark stores end offsets before a batch runs. Only a matching commit counts."""
    batches = []
    for key in object_keys(client, "checkpoints", f"{CHECKPOINT}/commits/"):
        name = key.rsplit("/", 1)[-1]
        if name.isdigit():
            batches.append(int(name))
    if not batches:
        raise AirflowFailException("Bronze has no committed checkpoint")
    key = f"{CHECKPOINT}/offsets/{max(batches)}"
    lines = client.get_object(Bucket="checkpoints", Key=key)["Body"].read().splitlines()
    offsets = json.loads(lines[2])[TOPIC]
    return {int(partition): int(offset) for partition, offset in offsets.items()}


def kafka_consumer_lag():
    from confluent_kafka import Consumer, TopicPartition

    offsets = committed_offsets(minio_client())
    consumer = Consumer(
        {"bootstrap.servers": BROKERS, "group.id": "airflow-quality", "enable.auto.commit": False}
    )
    lag = 0
    try:
        topic = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if topic.error or not topic.partitions:
            raise AirflowFailException(f"Cannot read {TOPIC} partitions: {topic.error}")
        for partition in topic.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=10)
            offset = offsets.get(partition, low)
            if not low <= offset <= high:
                raise AirflowFailException(f"Invalid Bronze offset for partition {partition}")
            lag += high - offset
    finally:
        consumer.close()
    if lag >= 100_000:
        raise AirflowFailException(f"Bronze is {lag} messages behind Kafka")
    return {"lag": lag}
