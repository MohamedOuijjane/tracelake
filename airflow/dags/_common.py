"""Helpers shared by tracelake DAGs."""

from __future__ import annotations

import json
import logging
import os
import subprocess
from collections.abc import Sequence
from datetime import timedelta
from urllib.request import Request, urlopen

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook

log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "tracelake",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SPARK_SUBMIT = "/opt/tracelake/spark/submit.sh"


def run_spark_job(job: str, arguments: Sequence[str]) -> None:
    """Submit a Python job from the scheduler to the existing Spark cluster."""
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


def todo(step: str, **_context) -> None:
    """Placeholder task body. Replace with the real implementation."""
    log.info("TODO: %s", step)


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
