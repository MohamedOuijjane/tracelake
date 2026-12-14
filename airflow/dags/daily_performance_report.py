"""Publish a daily RED report with 24-hour and 30-day availability and burn rates."""

from __future__ import annotations

import csv
import logging
from datetime import datetime, timedelta, timezone
from io import StringIO

from _common import DEFAULT_ARGS, minio_client, pipeline_running, query_trino, run_spark_job

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# Same availability objective as the Reliability dashboard.
SLO_TARGET = 0.99


def refresh_red_metrics(dag_run, data_interval_end: datetime) -> str:
    """Scheduled runs cover yesterday. Manual runs show today's simulation by default."""
    end = data_interval_end.astimezone(timezone.utc)
    day = end.date() - timedelta(days=1)
    if dag_run.run_type == "manual":
        end = dag_run.logical_date.astimezone(timezone.utc)
        day = end.date()
    if dag_run.conf and "report_date" in dag_run.conf:
        day = datetime.strptime(dag_run.conf["report_date"], "%Y-%m-%d").date()
    midnight = datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc)
    cutoff = min(end.replace(second=0, microsecond=0), midnight + timedelta(days=1))
    if cutoff <= midnight:
        raise AirflowException("The requested UTC date has no completed minutes yet")

    if dag_run.run_type != "manual" and not query_trino(
        f"""SELECT 1 FROM hudi.silver.spans WHERE "date" = '{day}' AND kind = 'SERVER' LIMIT 1"""
    ):
        raise AirflowSkipException(f"No server traffic for {day} UTC")
    if pipeline_running():
        logging.info("Using RED metrics maintained by pipeline_loop for %s", day)
    else:
        run_spark_job("gold_red_metrics", ["--date", day.isoformat()])
    return cutoff.isoformat()


def refresh_slo(cutoff: str) -> dict:
    """Read all three windows in one Trino snapshot, weighting by requests."""
    end = datetime.fromisoformat(cutoff)
    day = (end - timedelta(seconds=1)).date()
    start = datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc)
    seconds = int((end - start).total_seconds())
    rows = query_trino(f"""
        WITH traffic AS (
            SELECT service, request_count, error_count, p95_ms,
                   minute >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}' AS in_day,
                   minute >= TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}' - INTERVAL '1' DAY AS in_24h
            FROM hudi.gold.red_metrics
            WHERE minute >= TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}' - INTERVAL '30' DAY
              AND minute < TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}'
        )
        SELECT service,
               SUM(request_count) FILTER (WHERE in_day) AS requests,
               SUM(error_count) FILTER (WHERE in_day) AS errors,
               MAX(p95_ms) FILTER (WHERE in_day),
               SUM(request_count) FILTER (WHERE in_24h),
               SUM(error_count) FILTER (WHERE in_24h),
               SUM(request_count), SUM(error_count)
        FROM traffic
        GROUP BY service
        HAVING SUM(request_count) FILTER (WHERE in_day) > 0
        ORDER BY service
    """)
    if not rows:
        raise AirflowException(f"No Gold requests for {day} UTC. Check Bronze and pipeline_loop.")

    summary = []
    for service, requests, errors, p95, n24, e24, n30, e30 in rows:
        row = [service, requests, requests / seconds, errors, errors / requests, p95, SLO_TARGET]
        for total, failed in ((n24, e24), (n30, e30)):
            error_rate = failed / total
            burn_rate = round(error_rate / (1 - SLO_TARGET), 8)
            row.extend([1 - error_rate, burn_rate, round(1 - burn_rate, 8)])
        summary.append(row)
    return {"date": day.isoformat(), "rows": summary}


def build_daily_report(summary: dict) -> dict[str, str]:
    columns = [
        "service",
        "request_count",
        "requests_per_second",
        "error_count",
        "error_rate",
        "max_minute_p95_ms",
        "slo_target",
    ]
    for window in ("24h", "30d"):
        columns.extend(
            [f"availability_{window}", f"burn_rate_{window}", f"budget_remaining_{window}"]
        )
    output = StringIO()
    writer = csv.writer(output)
    writer.writerow(columns)
    writer.writerows(summary["rows"])
    return {"date": summary["date"], "csv": output.getvalue()}


def publish_daily_report(report: dict[str, str]) -> str:
    """Write the dated CSV to MinIO and return its location."""
    key = f"reports/{report['date']}.csv"
    minio_client().put_object(
        Bucket="gold",
        Key=key,
        Body=report["csv"].encode("utf-8"),
        ContentType="text/csv; charset=utf-8",
    )
    return f"s3://gold/{key}"


with DAG(
    dag_id="daily_performance_report",
    description="Summarise daily RED metrics and SLO burn per service",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["gold", "report"],
) as dag:
    start = EmptyOperator(task_id="start")
    refresh_red = PythonOperator(
        task_id="refresh_red_metrics",
        python_callable=refresh_red_metrics,
        execution_timeout=timedelta(minutes=20),
    )
    slo = PythonOperator(
        task_id="refresh_slo",
        python_callable=refresh_slo,
        op_kwargs={"cutoff": refresh_red.output},
    )
    build_report = PythonOperator(
        task_id="build_report",
        python_callable=build_daily_report,
        op_kwargs={"summary": slo.output},
    )
    publish = PythonOperator(
        task_id="publish_report",
        python_callable=publish_daily_report,
        op_kwargs={"report": build_report.output},
    )
    end = EmptyOperator(task_id="end")
    start >> refresh_red >> slo >> build_report >> publish >> end
