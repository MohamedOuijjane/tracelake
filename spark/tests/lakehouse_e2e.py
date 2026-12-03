"""Controlled Kafka -> Bronze -> Silver -> Gold -> Trino test, with isolated namespaces."""

import json
import os
import re
import time
import urllib.request

from jobs.bronze_ingest import to_bronze
from jobs.gold_red_metrics import HUDI_OPTIONS as GOLD_OPTIONS
from jobs.gold_red_metrics import red_metrics
from jobs.silver_service_calls import HUDI_OPTIONS as CALL_OPTIONS
from jobs.silver_service_calls import service_calls
from jobs.silver_spans import HUDI_OPTIONS as SPAN_OPTIONS
from jobs.silver_spans import deduplicate_spans, flatten_spans, split_valid

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark

run_id = os.environ["LAKEHOUSE_RUN_ID"]
if not re.fullmatch("[a-z][a-z0-9_]{1,40}", run_id):
    raise ValueError("Use a short lowercase run identifier starting with a letter")
topic = "lakehouse_e2e_" + run_id
uri = "thrift://lakehouse-metastore:9083"
bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
trino_url = os.environ["TRINO_URL"].rstrip("/")
spark = get_spark(
    "lakehouse-e2e",
    master="local[2]",
    include_packages=False,
    extra_conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "2"},
)
spark.sparkContext.setLogLevel("WARN")


def path(bucket, table):
    return f"s3a://{bucket}/e2e/{run_id}/{table}"


# Refuse to append to any prior run, including a partially completed run.
for bucket, table in [
    ("bronze", "otel_traces"),
    ("silver", "spans"),
    ("silver", "service_calls"),
    ("gold", "red_metrics"),
]:
    jpath = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path(bucket, table))
    if jpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(jpath):
        raise ValueError("Output already exists; choose a new run identifier")


def payload(span_id, parent, service, kind, duration):
    start = 1796256000000000000
    return json.dumps(
        {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [{"key": "service.name", "value": {"stringValue": service}}]
                    },
                    "scopeSpans": [
                        {
                            "spans": [
                                {
                                    "traceId": run_id,
                                    "spanId": span_id,
                                    "parentSpanId": parent,
                                    "name": "POST /e2e",
                                    "kind": kind,
                                    "startTimeUnixNano": str(start),
                                    "endTimeUnixNano": str(start + duration * 1000000),
                                    "attributes": [],
                                    "status": {"code": 1},
                                }
                            ]
                        }
                    ],
                }
            ]
        }
    )


client = payload("client", "", "orders", 3, 100)
server = payload("server", "client", "payments", 2, 80)
spark.createDataFrame([(client,), (server,), (server,)], ["value"]).write.format("kafka").option(
    "kafka.bootstrap.servers", bootstrap
).option("topic", topic).save()
raw = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("subscribe", topic)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)
assert raw.count() == 3
bronze_path = path("bronze", "otel_traces")
to_bronze(raw).write.mode("errorifexists").partitionBy("date", "hour").parquet(bronze_path)
bronze = spark.read.parquet(bronze_path)
assert bronze.count() == 3
assert bronze.select("kafka_partition", "kafka_offset").distinct().count() == 3
print("BRONZE_ROWS 3; UNIQUE_KAFKA_OFFSETS 3", flush=True)
valid, quarantine = split_valid(flatten_spans(bronze))
assert quarantine.count() == 0
spans = deduplicate_spans(valid)
calls = service_calls(spans)
gold = red_metrics(spans)
assert spans.count() == 2 and calls.count() == 1 and gold.count() == 1


def write(frame, bucket, options):
    table = options["hoodie.table.name"]
    database = bucket + "_e2e_" + run_id
    output = path(bucket, table)
    config = {
        **options,
        **trino_table_options(spark, output, uri),
        **hive_sync_options(uri, database, table, read_optimized=bucket == "silver"),
        "hoodie.metadata.enable": "false",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }
    frame.write.format("hudi").options(**config).mode("append").save(output)
    print("HUDI_TABLE", database, table, spark.read.format("hudi").load(output).count(), flush=True)
    return "hudi." + database + "." + table


span_table = write(spans, "silver", SPAN_OPTIONS)
call_table = write(calls, "silver", CALL_OPTIONS)
gold_table = write(gold, "gold", GOLD_OPTIONS)


def query(sql):
    req = urllib.request.Request(
        trino_url + "/v1/statement", data=sql.encode(), headers={"X-Trino-User": "lakehouse-e2e"}
    )
    rows = []
    while True:
        with urllib.request.urlopen(req, timeout=60) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError(result["error"]["message"])
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            break
        time.sleep(0.1)
        req = urllib.request.Request(result["nextUri"], headers={"X-Trino-User": "lakehouse-e2e"})
    print("TRINO", sql, rows, flush=True)
    return rows


for table, expected in [(span_table, 2), (call_table, 1), (gold_table, 1)]:
    assert query("SELECT count(*) FROM " + table) == [[expected]]
    query("SELECT * FROM " + table + " LIMIT 3")
assert query(f"SELECT caller, callee, duration_ms, server_duration_ms FROM {call_table}") == [
    ["orders", "payments", 100.0, 80.0]
]
assert query(f"SELECT service, request_count, error_count, p50_ms FROM {gold_table}") == [
    ["payments", 1, 0, 80.0]
]
print("E2E_PASSED", run_id, flush=True)
spark.stop()
