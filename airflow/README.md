# airflow

Airflow 2.10.5 with LocalExecutor and its own Postgres. DAGs are mounted read only from [dags/](dags). New DAGs start paused.

| DAG | Schedule | Purpose |
|---|---|---|
| `daily_performance_report` | 06:00 daily | RED and SLO summary for yesterday |
| `hudi_maintenance` | 02:00 daily | Compaction, clustering, cleaning |
| `model_retrain` | Monday 03:00 | Retrain the KMeans anomaly model |
| `data_quality` | hourly at :15 | Freshness, volume, key and completeness checks |

All tasks are placeholders that log a TODO. Each TODO comment says what the real task should do.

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

## Tests

```
pip install -r airflow/requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
pytest -q airflow/tests
```
