"""Helpers shared by tracelake DAGs."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Sequence
from datetime import timedelta
from urllib.request import Request, urlopen

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook

DEFAULT_ARGS = {
    "owner": "tracelake",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SPARK_SUBMIT = "/opt/tracelake/spark/submit.sh"


def run_spark_job(job: str, arguments: Sequence[str]) -> None:
    """Submit a Python job from the scheduler to the existing Spark cluster."""
    if job in {"hudi_maintenance", "train_anomaly_model"} and pipeline_running():
        raise AirflowException(
            f"Schedule {job} outside the live pipeline window. Both worker cores are in use."
        )
    spark = BaseHook.get_connection("tracelake_spark")
    minio = BaseHook.get_connection("tracelake_minio")
    environment = {
        **os.environ,
        "SPARK_MASTER_URL": f"{spark.host}:{spark.port}",
        "S3_ENDPOINT": minio.extra_dejson["endpoint_url"],
        "MINIO_ROOT_USER": minio.login,
        "MINIO_ROOT_PASSWORD": minio.password,
    }
    subprocess.run(["bash", SPARK_SUBMIT, job, *arguments], env=environment, check=True)


def minio_client():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id="tracelake_minio").get_conn()


def pipeline_running() -> bool:
    """The live loop owns the second worker core and the Gold writer."""
    master = BaseHook.get_connection("tracelake_spark")
    host = master.host.removeprefix("spark://")
    with urlopen(f"http://{host}:8080/json/", timeout=10) as response:
        apps = json.load(response)["activeapps"]
    return any(app["name"] == "pipeline_loop" for app in apps)


def query_trino(sql: str) -> list[list[object]]:
    """Run a query using the Trino connection created by airflow-init."""
    connection = BaseHook.get_connection("tracelake_trino")
    protocol = connection.extra_dejson.get("protocol", "http")
    request = Request(
        f"{protocol}://{connection.host}:{connection.port or 8080}/v1/statement",
        data=sql.encode("utf-8"),
        headers={
            "Content-Type": "text/plain; charset=utf-8",
            "X-Trino-User": connection.login or "airflow",
            "X-Trino-Time-Zone": "UTC",
        },
        method="POST",
    )
    rows = []
    while True:
        with urlopen(request, timeout=30) as response:
            page = json.load(response)

        error = page.get("error")
        if error:
            raise AirflowException(f"Trino query failed: {error['message']}")
        rows.extend(page.get("data") or [])

        next_uri = page.get("nextUri")
        if not next_uri:
            return rows
        request = Request(next_uri)
