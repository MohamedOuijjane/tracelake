"""Verify canonical Hudi tables through the team's Trino service.

Initialization is explicit and refuses every pre-existing output prefix. It replays
existing Bronze through the existing writers; it never seeds or overwrites Bronze.
"""

import argparse
import http.client
import json
import re
import time
import urllib.parse

from common.spark_session import get_spark
from jobs import gold_red_metrics, silver_service_calls, silver_spans

TABLES = [("silver", "spans"), ("silver", "service_calls"), ("gold", "red_metrics")]


TRUSTED_TRINO_ORIGIN = "http://trino:8080"


def _trino_target(url, *, endpoint=False):
    """Validate a URL before using its request target on the fixed Trino connection."""
    if (
        not isinstance(url, str)
        or not url
        or any(ord(char) <= 32 or ord(char) >= 127 for char in url)
        or "\\" in url
        or "#" in url
        or re.search(r"%(?![0-9a-fA-F]{2})", url)
    ):
        raise ValueError("Malformed Trino URL")
    try:
        parsed = urllib.parse.urlsplit(url)
        origin = (parsed.scheme, parsed.hostname, parsed.port)
    except ValueError as error:
        raise ValueError("Malformed Trino URL") from error
    if (
        origin != ("http", "trino", 8080)
        or parsed.netloc != "trino:8080"
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise ValueError(f"Trino URL must use trusted origin {TRUSTED_TRINO_ORIGIN}")
    if endpoint:
        if parsed.path not in ("", "/") or "?" in url:
            raise ValueError("Trino endpoint must be the trusted origin without a path or query")
        return "/v1/statement"
    try:
        decoded = urllib.parse.unquote(
            parsed.path + ("?" + parsed.query if parsed.query else ""), errors="strict"
        )
    except UnicodeError as error:
        raise ValueError("Malformed Trino pagination path") from error
    if (
        not parsed.path.startswith("/v1/statement/")
        or any(ord(char) <= 32 or ord(char) >= 127 for char in decoded)
        or "\\" in decoded
        or any(segment in (".", "..") for segment in decoded.split("/"))
    ):
        raise ValueError("Invalid Trino pagination path")
    return parsed.path + ("?" + parsed.query if parsed.query else "")


def query(endpoint, sql):
    target = _trino_target(endpoint, endpoint=True)
    # The network destination is literal, never derived from response content.
    # HTTPConnection ignores proxy environment variables and does not follow redirects.
    connection = http.client.HTTPConnection("trino", 8080, timeout=30)
    method, body = "POST", sql.encode()
    rows = []
    deadline = time.monotonic() + 120
    try:
        while time.monotonic() < deadline:
            connection.request(
                method, target, body=body, headers={"X-Trino-User": "lakehouse-verification"}
            )
            with connection.getresponse() as response:
                if 300 <= response.status < 400:
                    raise RuntimeError("Trino redirects are not allowed")
                if response.status != 200:
                    raise RuntimeError(f"Trino HTTP request failed: {response.status}")
                result = json.load(response)
            if "error" in result:
                raise RuntimeError(result["error"]["message"])
            rows.extend(result.get("data", []))
            if "nextUri" not in result:
                print("TRINO", sql, rows, flush=True)
                return rows
            target = _trino_target(result["nextUri"])
            method, body = "GET", None
            time.sleep(0.1)
        raise TimeoutError(f"Trino query exceeded 120 seconds: {sql}")
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--initialize-empty-outputs", action="store_true")
    parser.add_argument("--trino-url", default=TRUSTED_TRINO_ORIGIN)
    args = parser.parse_args()
    _trino_target(args.trino_url, endpoint=True)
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
