"""Hourly data quality checks across Bronze, Silver and Gold."""

from __future__ import annotations

import json
from datetime import datetime
from urllib.request import Request, urlopen

from _common import DEFAULT_ARGS, todo

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.hooks.base import BaseHook
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


def check_silver_keys_unique() -> None:
    """Check that each trace_id and span_id pair is unique in Silver."""
    sql = """
        SELECT trace_id, span_id, COUNT(*) AS occurrences
        FROM hudi.silver.spans
        GROUP BY trace_id, span_id
        HAVING COUNT(*) > 1
        LIMIT 1
    """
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

    duplicate = None
    while True:
        with urlopen(request, timeout=30) as response:
            page = json.load(response)

        if "error" in page:
            raise AirflowException(f"Trino query failed: {page['error']['message']}")
        if page.get("data"):
            duplicate = page["data"][0]

        next_uri = page.get("nextUri")
        if not next_uri:
            break
        request = Request(next_uri)

    if duplicate is not None:
        trace_id, span_id, occurrences = duplicate
        raise AirflowFailException(
            f"Duplicate Silver span: trace_id={trace_id}, span_id={span_id}, "
            f"occurrences={occurrences}"
        )


CHECKS = {
    "bronze_freshness": "latest Bronze partition is less than 15 minutes old",
    "bronze_volume": "row count in the last hour is within 3 std of the 7 day mean",
    "silver_keys_unique": "no duplicate (trace_id, span_id) in silver.spans",
    "silver_required_fields": "trace_id, span_id, service, start_ts are never null",
    "silver_compaction_lag": "pending MoR log files below threshold",
    "gold_completeness": "every active service has a row for each minute of the last hour",
    "kafka_consumer_lag": "bronze_ingest lag on otel.traces below 100k",
}

with DAG(
    dag_id="data_quality",
    description="Freshness, volume, uniqueness and completeness checks",
    schedule="15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["quality"],
) as dag:
    start = EmptyOperator(task_id="start")

    # TODO: on failure, publish a message to the alerts topic and fail the task.
    report = PythonOperator(
        task_id="publish_results",
        python_callable=todo,
        op_kwargs={"step": "write check results to s3://gold/quality/ and alerts topic"},
        trigger_rule="all_done",
    )
    # A terminal task with the default success rule propagates failures to the DAG run.
    checks_passed = EmptyOperator(task_id="checks_passed", trigger_rule="all_success")

    for check_id, description in CHECKS.items():
        check_callable = todo
        check_kwargs = {"step": description}
        if check_id == "silver_keys_unique":
            check_callable = check_silver_keys_unique
            check_kwargs = {}

        task = PythonOperator(
            task_id=check_id,
            python_callable=check_callable,
            op_kwargs=check_kwargs,
        )
        start >> task >> [report, checks_passed]
