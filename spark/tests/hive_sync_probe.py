"""Isolated compatibility probe; never writes a production table path."""

import os

from jobs.silver_spans import HUDI_OPTIONS

from common.hudi import hive_sync_options, trino_table_options
from common.spark_session import get_spark

spark = get_spark(
    "hive-sync-compatibility",
    master="local[2]",
    include_packages=False,
    extra_conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "2"},
)
name = os.environ["PROBE_NAME"]
output = "s3a://silver/" + name
uri = os.environ.get("HIVE_METASTORE_URI", "thrift://lakehouse-metastore:9083")
df = spark.sql(
    "SELECT 'probe-trace' trace_id, 'probe-span' span_id, "
    "timestamp '2026-12-03 00:00:00' end_ts, '2026-12-03' date"
)
options = {
    **HUDI_OPTIONS,
    **trino_table_options(spark, output, uri),
    **hive_sync_options(uri, "default", name, read_optimized=True),
    "hoodie.table.name": name,
    "hoodie.metadata.enable": "false",
    "hoodie.upsert.shuffle.parallelism": "2",
}
print("PROBE_START", name, output, flush=True)
try:
    df.write.format("hudi").options(**options).mode("append").save(output)
except Exception:
    print("PROBE_HUDI_ROW_COUNT", spark.read.format("hudi").load(output).count(), flush=True)
    raise
print("PROBE_SYNC_PASSED", name, flush=True)
spark.stop()
