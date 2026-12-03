"""Verify canonical Hudi tables through the team's Trino service.

Initialization is explicit and refuses every pre-existing output prefix. It replays
existing Bronze through the existing writers; it never seeds or overwrites Bronze.
"""

import argparse
import json
import time
import urllib.request

from common.spark_session import get_spark
from jobs import gold_red_metrics, silver_service_calls, silver_spans

TABLES = [("silver", "spans"), ("silver", "service_calls"), ("gold", "red_metrics")]


def query(endpoint, sql):
    request = urllib.request.Request(
        endpoint.rstrip("/") + "/v1/statement",
        data=sql.encode(),
        headers={"X-Trino-User": "lakehouse-verification"},
    )
    rows = []
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        with urllib.request.urlopen(request, timeout=30) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError(result["error"]["message"])
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            print("TRINO", sql, rows, flush=True)
            return rows
        request = urllib.request.Request(
            result["nextUri"], headers={"X-Trino-User": "lakehouse-verification"}
        )
        time.sleep(0.1)
    raise TimeoutError(f"Trino query exceeded 120 seconds: {sql}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--initialize-empty-outputs", action="store_true")
    parser.add_argument("--trino-url", default="http://trino:8080")
    args = parser.parse_args()
    spark = get_spark("lakehouse-canonical-verification", include_packages=False)
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.initialize_empty_outputs:
            # All outputs must be absent before the first write, including partial data.
            for database, table in TABLES:
                path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
                    f"s3a://{database}/{table}"
                )
                filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
                if filesystem.exists(path):
                    raise RuntimeError(f"Refusing initialization: output already exists at {path}")
            bronze = spark.read.parquet("s3a://bronze/otel_traces")
            bronze_count = bronze.count()
            if not bronze_count:
                raise RuntimeError(
                    "Canonical Bronze is empty; send telemetry through the collector first"
                )
            print("BRONZE_ROWS", bronze_count, flush=True)
            uri = "thrift://hive-metastore:9083"
            silver_spans.run(spark, hive_metastore_uri=uri)
            silver_service_calls.run(spark, hive_metastore_uri=uri)
            gold_red_metrics.run(spark, hive_metastore_uri=uri)
        query(args.trino_url, "SHOW TABLES FROM hudi.silver")
        query(args.trino_url, "SHOW TABLES FROM hudi.gold")
        for database, table in TABLES:
            expected = spark.read.format("hudi").load(f"s3a://{database}/{table}").count()
            actual = query(args.trino_url, f"SELECT count(*) FROM hudi.{database}.{table}")
            if expected < 1 or actual != [[expected]]:
                raise RuntimeError(
                    f"{database}.{table}: Hudi={expected}, Trino={actual}; check compaction"
                )
            query(args.trino_url, f"SELECT * FROM hudi.{database}.{table} LIMIT 1")
        print("CANONICAL_VERIFICATION_PASSED", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
