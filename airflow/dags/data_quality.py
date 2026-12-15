"""Hourly checks across the live Bronze, Silver, Gold and Kafka pipeline."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import _quality
from _common import DEFAULT_ARGS, minio_client

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

CHECKS = (
    _quality.bronze_freshness,
    _quality.bronze_volume,
    _quality.silver_keys_unique,
    _quality.silver_required_fields,
    _quality.silver_compaction_lag,
    _quality.gold_completeness,
    _quality.kafka_consumer_lag,
)


def publish_failure(run_id, payload):
    from confluent_kafka import Producer

    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    producer = Producer(
        {
            "bootstrap.servers": _quality.BROKERS,
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
        }
    )
    producer.produce("alerts", key=run_id, value=payload, on_delivery=delivered)
    if producer.flush(20) or errors:
        raise AirflowException(f"Could not deliver quality alert to Kafka: {errors}")


def publish_results(dag_run, ti):
    """Keep a report even when a check fails. Never swallow an upstream failure."""
    states = {task.task_id: task.state for task in dag_run.get_task_instances()}
    results = {}
    failed = []
    for check in CHECKS:
        name = check.__name__
        state = states.get(name, "missing")
        results[name] = {"state": state}
        if state == "success":
            results[name]["metrics"] = ti.xcom_pull(task_ids=name)
        else:
            failed.append(name)

    run_id = dag_run.run_id
    key = f"quality/{run_id}.json"
    payload = json.dumps(
        {"type": "data_quality", "run_id": run_id, "failed": failed, "checks": results}
    ).encode()
    try:
        minio_client().put_object(
            Bucket="gold", Key=key, Body=payload, ContentType="application/json"
        )
    finally:
        # A MinIO outage can itself be the reason that several checks failed.
        if failed:
            publish_failure(run_id, payload)
    if failed:
        raise AirflowFailException(f"Failed quality checks: {', '.join(failed)}. See gold/{key}")
    return f"s3://gold/{key}"


with DAG(
    dag_id="data_quality",
    description="Freshness, volume, uniqueness, completeness and lag checks",
    schedule="15 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args=DEFAULT_ARGS,
    tags=["quality"],
) as dag:
    start = EmptyOperator(task_id="start")
    report = PythonOperator(
        task_id="publish_results",
        python_callable=publish_results,
        trigger_rule="all_done",
    )
    checks_passed = EmptyOperator(task_id="checks_passed")
    for check in CHECKS:
        task = PythonOperator(
            task_id=check.__name__,
            python_callable=check,
            execution_timeout=timedelta(minutes=10),
        )
        start >> task >> [report, checks_passed]
