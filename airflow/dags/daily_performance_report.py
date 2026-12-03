"""Daily performance report: yesterday's RED metrics and SLOs per service."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from io import StringIO

from _common import DEFAULT_ARGS, query_trino, todo

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


def build_daily_report(data_interval_start: datetime) -> dict[str, str]:
    """Render one daily RED summary per service."""
    report_date = data_interval_start.astimezone(timezone.utc).date().isoformat()
    rows = query_trino(f"""
        SELECT
            service,
            SUM(request_count) AS request_count,
            CAST(SUM(request_count) AS DOUBLE) / 86400 AS requests_per_second,
            SUM(error_count) AS error_count,
            CAST(SUM(error_count) AS DOUBLE) / NULLIF(SUM(request_count), 0) AS error_rate,
            MAX(p95_ms) AS max_minute_p95_ms
        FROM hudi.gold.red_metrics
        WHERE "date" = '{report_date}'
        GROUP BY service
        ORDER BY service
    """)

    output = StringIO()
    writer = csv.writer(output)
    writer.writerow(
        [
            "service",
            "request_count",
            "requests_per_second",
            "error_count",
            "error_rate",
            "max_minute_p95_ms",
        ]
    )
    writer.writerows(rows)
    return {"date": report_date, "csv": output.getvalue()}


def publish_daily_report(report: dict[str, str]) -> str:
    """Write the dated CSV to MinIO and return its location."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    key = f"reports/{report['date']}.csv"
    client = S3Hook(aws_conn_id="tracelake_minio").get_conn()
    client.put_object(
        Bucket="gold",
        Key=key,
        Body=report["csv"].encode("utf-8"),
        ContentType="text/csv; charset=utf-8",
    )
    return f"s3://gold/{key}"


with DAG(
    dag_id="daily_performance_report",
    description="Summarise yesterday's RED metrics and SLO burn per service",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["gold", "report"],
) as dag:
    start = EmptyOperator(task_id="start")

    # TODO: run gold_red_metrics.py for {{ ds }} on the Spark cluster.
    refresh_red = PythonOperator(
        task_id="refresh_red_metrics",
        python_callable=todo,
        op_kwargs={"step": "spark-submit gold_red_metrics --date {{ ds }}"},
    )

    # TODO: compute gold.slo for the 24 h and 30 d windows.
    refresh_slo = PythonOperator(
        task_id="refresh_slo",
        python_callable=todo,
        op_kwargs={"step": "spark-submit gold_slo --date {{ ds }}"},
    )

    build_report = PythonOperator(
        task_id="build_report",
        python_callable=build_daily_report,
    )

    publish = PythonOperator(
        task_id="publish_report",
        python_callable=publish_daily_report,
        op_kwargs={"report": build_report.output},
    )

    end = EmptyOperator(task_id="end")

    start >> [refresh_red, refresh_slo] >> build_report >> publish >> end
