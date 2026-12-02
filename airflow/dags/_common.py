"""Helpers shared by tracelake DAGs."""

from __future__ import annotations

import json
import logging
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

SPARK_SUBMIT = "docker compose exec -T spark-master bash /opt/tracelake/spark/submit.sh"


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
