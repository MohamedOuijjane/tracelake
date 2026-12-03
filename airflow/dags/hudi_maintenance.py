"""Compact Silver spans and clean old Hudi file versions."""

from __future__ import annotations

from datetime import datetime, timezone

from _common import DEFAULT_ARGS, run_spark_job

from airflow import DAG
from airflow.operators.python import PythonOperator

with DAG(
    dag_id="hudi_maintenance",
    description="Compact Silver spans and clean old file versions",
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["hudi", "maintenance"],
) as dag:
    compact = PythonOperator(
        task_id="compact_silver_spans",
        python_callable=run_spark_job,
        op_kwargs={"job": "hudi_maintenance", "arguments": ["compact"]},
    )
    clean = PythonOperator(
        task_id="clean_silver_spans",
        python_callable=run_spark_job,
        op_kwargs={"job": "hudi_maintenance", "arguments": ["clean"]},
    )
    compact >> clean
