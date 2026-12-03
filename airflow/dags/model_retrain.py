"""Weekly retrain of the KMeans anomaly model on recent RED metrics."""

from __future__ import annotations

from datetime import datetime, timezone

from _common import DEFAULT_ARGS, run_spark_job

from airflow import DAG
from airflow.operators.python import PythonOperator

with DAG(
    dag_id="model_retrain",
    description="Retrain KMeans on the last 7 days of gold.red_metrics",
    schedule="0 3 * * 1",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ml", "anomaly"],
) as dag:
    PythonOperator(
        task_id="train_model",
        python_callable=run_spark_job,
        op_kwargs={
            "job": "train_anomaly_model",
            "arguments": [
                "--training-end",
                "{{ (logical_date if dag_run.run_type == 'manual' else data_interval_end) | ts }}",
            ],
        },
    )
