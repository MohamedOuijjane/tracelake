# Kafka-to-Trino integration milestone

Branch `feat/lakehouse-e2e` is stacked on unmerged PR #72 at `0e9d6d5`.
Latest fetched `origin/develop` was `099b8cf`, already contained in that base.
The eventual PR depends on #72: target that feature branch while it is unmerged,
or retarget/rebase onto develop after #72 merges. Do not merge this independently
before the Hive Sync runtime/helper changes are available.

## Actual results

Run `r20261203b` used a new Kafka topic `lakehouse_e2e_r20261203b`, unique MinIO
prefixes `s3a://<bucket>/e2e/r20261203b/<table>`, and separate Hive schemas
`silver_e2e_r20261203b` / `gold_e2e_r20261203b`. Existing output prefixes are
rejected before writing. No production table location or data was replaced.

The harness produced three controlled OTLP-shaped JSON messages to the real
Kafka broker (CLIENT, SERVER, duplicate SERVER), read them back with the Spark
Kafka connector, applied the existing `to_bronze` function, and persisted/read
partitioned Parquet. It then reused Ilyas's flattening, validation, deduplication,
call pairing and RED aggregation functions without changing their business logic.

| Boundary | Verified result |
|---|---|
| Kafka / persisted Bronze | 3 messages, 3 distinct partition/offset pairs |
| Silver spans | 2 rows; duplicate server removed; no quarantine rows |
| Silver service_calls | 1 row: orders -> payments, client 100 ms, server 80 ms |
| Gold red_metrics | 1 row: payments, requests 1, errors 0, p50 80 ms |
| Hive Sync / Trino | All three discovered and queried; counts 2 / 1 / 1 |

The Spark integration container exited 0 with `E2E_PASSED r20261203b`.
Regression suite: **20 passed in 89.72 seconds**. Repository-wide Ruff lint and
format checks passed (29 Python files). No dependency versions changed.
This is bounded Kafka ingestion through the existing Bronze transformation;
collector/service traffic generation, continuous streaming checkpoints and
Airflow scheduling were not exercised.

## Compatible endpoint and owner handoff

After Docker Desktop restarted, the original compatible Trino could not bind
host port 8084 because unrelated `busbook-ticket-service` owns it. That service
was left untouched. Lakehouse Compose now accepts `LAKEHOUSE_TRINO_PORT`
(default 8084); this workstation uses **18084**. The service also has the unique
Docker-network alias **lakehouse-trino**, so container clients can use
`http://lakehouse-trino:8080` without ambiguity with the original core Trino.

**Ali / Grafana:** No Grafana container is running. Its committed datasource is
`grafana/provisioning/datasources/trino.yaml`, URL `http://trino:8080`. That shared
service alias does not explicitly select the compatible catalog when both
stacks run. Ali should provision `http://lakehouse-trino:8080` for containerized
Grafana, or the configured host port for clients outside Docker, and verify a
range covering the synthetic event date 2026-12-03. No Grafana/SQL files were
changed here. Existing SQL columns/contracts remain intact.

**Ilyas:** No transformation defect was observed in the controlled case. This
test does not establish arbitrary malformed-payload or live streaming behavior.

Automatic compaction is not implemented by this milestone. New MoR inserts were
visible immediately; existing manual compaction instructions and update-freshness
limitations in `docs/lakehouse.md` still apply.

## Reproduce safely

Use a new lowercase alphanumeric/underscore run ID starting with a letter, a
new Kafka topic, and an initialized compatible stack from `docs/lakehouse.md`.
Keep `.env` ignored; use the intended Compose project explicitly. If 8084 is
occupied, set `LAKEHOUSE_TRINO_PORT=18084` before starting compatible Trino.

```sh
# From this branch's repository root, with .env configured:
docker compose --env-file .env --profile core up -d kafka minio minio-init
docker compose --env-file .env exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic lakehouse_e2e_runnew1 \
  --partitions 1 --replication-factor 1

docker compose --env-file .env -f lakehouse/compose.hive3.yml run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  -e LAKEHOUSE_RUN_ID=runnew1 -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e TRINO_URL=http://lakehouse-trino:8080 \
  spark --master 'local[2]' --driver-memory 1g \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.jars.ivy=/tmp/.ivy2 /opt/tracelake/spark/tests/lakehouse_e2e.py
```

Use a new run ID after a partial failure rather than deleting or replacing data.
Retain the test topic, schemas and objects for inspection. The test user needs
permission to create isolated schemas/tables and write only its unique prefixes.
