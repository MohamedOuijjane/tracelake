# airflow

Airflow 2.10.5 with LocalExecutor and its own Postgres. DAGs are mounted read only from [dags/](dags). New DAGs start paused.

| DAG | Schedule | Purpose |
|---|---|---|
| `daily_performance_report` | 06:00 daily | Daily RED CSV in MinIO |
| `hudi_maintenance` | 02:00 daily | Compact Silver spans, then clean old file versions |
| `model_retrain` | Monday 03:00 | Save dated KMeans models trained on the previous seven days |
| `data_quality` | hourly at :15 | Check that Silver span keys are unique |

The table lists the implemented actions. Tasks that still call `todo` log the planned action.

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
