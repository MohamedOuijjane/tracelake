# airflow

Airflow 2.10.5 with LocalExecutor and its own Postgres. DAGs are mounted read only from [dags/](dags). New DAGs start paused.

| DAG | Schedule | Purpose |
|---|---|---|
| `daily_performance_report` | 06:00 UTC daily | Daily RED CSV and availability budgets in MinIO |
| `hudi_maintenance` | 02:00 daily | Compact Silver spans, then clean old file versions |
| `model_retrain` | Monday 03:00 | Save dated KMeans models trained on the previous seven days |
| `data_quality` | hourly at :15 | Seven checks across Bronze, Silver, Gold and Kafka |

## During a simulation

Start the [live pipeline](../docs/demo.md) with traffic. If using `make demo-lite`, run `make airflow-on` first. After Gold contains at least six minutes of recent traffic, run `make demo-checks` once. It enables the quality and daily report schedules and submits a manual run of each. Confirm the results in the Airflow Grid. The two Spark maintenance and training DAGs stay paused on a new installation. They refuse to submit while `pipeline_loop` is active.

| Check | Condition for success |
|---|---|
| Bronze freshness | Latest committed Parquet file is less than 15 minutes old |
| Bronze volume | Rows arrived in the last hour. With at least two active comparison days out of seven, the count is within three standard deviations for the same hour |
| Silver keys | Unique pairs of `trace_id` and `span_id` |
| Silver fields | At least one row and no empty trace ID, span ID, service or start time |
| Silver compaction | Estimated outstanding log file count below 100 by default, grouped by partition and file ID |
| Gold completeness | Each Silver SERVER service-minute in the hour ending five minutes ago has requests in RED. An empty window fails |
| Kafka lag | Fewer than 100,000 messages between the last committed Bronze checkpoint and Kafka high watermarks |

Check results go to `gold/quality/<run_id>.json`. A failed check also sends a `data_quality` event to the Kafka topic `alerts` and fails the run. With fewer than two comparison days, `baseline_ready` is false and only the nonzero volume check applies.

The Silver SQL checks and the expected minutes for Gold use [Trino's read-optimized view](../docs/lakehouse-canonical.md). Updates still in Hudi log files become visible after compaction. The log count is an estimate based on file names.

On the single Compose host, Spark and the scheduler share the read-only `spark-loop-lock` volume. `submit.sh` holds an exclusive directory lock during the live loop and takes a shared lock for conflicting batch submissions. Airflow checks the same lock locally. Exit code 75 indicates a conflicting submission. The OS releases the lock on exit. Use the provided launcher for this coordination.

The scheduled report covers the previous UTC day and skips days without server traffic. A manual run covers today up to the last complete minute by default. Use the run configuration `{"report_date":"2026-12-15"}` to select a date. During live traffic, the report reads Gold maintained by the loop. When the loop is idle it first submits `gold_red_metrics` for the selected day. The file `gold/reports/YYYY-MM-DD.csv` includes the maximum minute p95 and request-weighted availability, burn rate and remaining error budget over 24 hours and 30 days. The target is 99% as in [Reliability](../grafana/README.md). Windows reflect the data available since collection began.

UI: http://localhost:8081, login from `.env`.

## Connections

`airflow-init` registers the following connections in Airflow's metadata database after migration.

| ID | Engine | Docker address |
|---|---|---|
| `tracelake_spark` | Spark Standalone | `spark://spark-master:7077` |
| `tracelake_trino` | Trino, catalog `hudi` | `http://trino:8080` |
| `tracelake_minio` | MinIO, S3-compatible | `http://minio:9000` |

The MinIO connection uses `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`.

To verify that the scheduler can resolve all three connection IDs, run:

```bash
docker compose --profile full exec -T airflow-scheduler python - <<'PY'
from airflow.hooks.base import BaseHook

for conn_id in ("tracelake_spark", "tracelake_trino", "tracelake_minio"):
    BaseHook.get_connection(conn_id)
    print(conn_id)
PY
```

## Spark jobs from the scheduler

`make up-full` builds the scheduler image with the Spark 3.5.5 client and Python 3.10 to match the worker. The DAGs submit to the existing cluster using `tracelake_spark` and take their S3 endpoint and credentials from `tracelake_minio`.

To check the scheduler image locally in Bash, build it and ask the Spark client for its version in an isolated container.

```bash
docker compose --env-file .env.example --profile full build airflow-scheduler
MSYS_NO_PATHCONV=1 docker run --rm --pull never --network none \
  --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 \
  --entrypoint /opt/spark/bin/spark-submit tracelake-airflow-scheduler:2.10.5 --version
```

The expected Spark version is 3.5.5. The job checks below exercise the cluster and stored data.

- For [`hudi_maintenance`](dags/hudi_maintenance.py), start with data and uncompacted log files in `s3a://silver/spans`. Run during a free batch slot with the Silver writer idle. Verify that the compaction task completes a Hudi compaction and that the cleaner runs afterward with a 24-commit retention policy.
- For [`model_retrain`](dags/model_retrain.py), provide several distinct RED training rows per service. After a successful run, check for the timestamped directory under `s3a://gold/models/red_kmeans_versions/` in MinIO. The timestamp is taken from the interval end for a scheduled run and the logical date for a manual run.

## Tests

```
pip install -r airflow/requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
pytest -q airflow/tests
```
