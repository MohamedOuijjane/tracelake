# Lakehouse MVP: Hive Sync and Trino

The opt-in Hive 3.1.3 stack supports Hudi 1.0.2 Hive Sync with Spark 3.5.5
and Trino 470. The original main Compose Hive 4.0.1 service remains unchanged.
Hive 4 rejects this writer's legacy `get_table` Thrift call after the data commit.
See [recorded compatibility results](hive-sync-compatibility-test.md).

## Start the compatible catalog

Run from the feature worktree root. Supply your existing `.env` through
`--env-file`. On a fresh checkout, copy `.env.example` to `.env` and set the local credentials; keep `.env` untracked.
MinIO and its initialized buckets must already be running on network `tracelake`.
The opt-in stack creates its own PostgreSQL volume, `tracelake-lakehouse_hive3-db`.
Never point it at the Hive 4 metadata database. The verified local stack uses
project `tracelake-lakehouse-review`; add `-p tracelake-lakehouse-review` to reuse
that running stack on this workstation. Run one compatible catalog stack on
the shared network.

```powershell
$envFile = '.env'
$compose = 'lakehouse/compose.hive3.yml'
# Fresh-machine prerequisites: creates only MinIO and initializes its buckets.
docker compose --env-file $envFile --profile core up -d minio minio-init
docker compose --env-file $envFile -f $compose build metastore
docker compose --env-file $envFile -f $compose up -d metastore-db
# Run ONCE, only on this fresh Hive 3 database:
docker compose --env-file $envFile -f $compose run --rm -e INITIALIZE_SCHEMA=true metastore initialize
# Normal starts validate the schema and do not initialize it again:
docker compose --env-file $envFile -f $compose up -d metastore trino
docker compose --env-file $envFile -f $compose ps
```

Hive 3.1.3 uses schema version **3.1.0**. The startup wrapper runs `schematool
-info` and `-validate`; initialization requires explicit opt-in. It writes database/S3 settings to private XML with escaped values and avoids the
official entrypoint's shell tracing of credentials. The image enables the S3A
jars already shipped with its Hadoop 3.1.0 distribution, and retains PostgreSQL
JDBC 42.7.5. Spark's Hadoop/S3A versions remain unchanged.

The JDBC build stage permits HTTPS only for both initial requests and redirects,
requires TLS 1.2 or newer, and verifies certificates against an explicitly
installed CA bundle. The final image declares `USER hive:hive` (UID/GID 1000).
Root is used only during the image build to provision directories. Runtime
configuration, warehouse, logs and home directories belong to `hive`; the private
configuration directory is mode 0700 and its generated XML is 0600. The startup
script and JDBC jar are root-owned, read-only files, with traversable parent
directories. No insecure TLS verification bypass is used.

Trino is available on host port **8084** by default, with its own `hudi` catalog pointing at
`thrift://lakehouse-metastore:9083`. Existing Trino on port 8082 continues to
use the original catalog. Dashboard connections must use the compatible Trino
endpoint to see these registrations; this change does not modify Grafana or
Ali's existing SQL contracts.

Set `LAKEHOUSE_TRINO_PORT` to an available host port before Compose startup if
8084 is occupied (for example, `$env:LAKEHOUSE_TRINO_PORT='18084'` in PowerShell).
Containers should use the unique compatible alias `http://lakehouse-trino:8080`,
not the shared `trino` service alias. Grafana provisioning remains owned by Ali.

## Write the three tables

The opt-in stack includes a one-shot Spark service mounting this feature
worktree. It uses `local[2]`, the existing pinned image and a separate Ivy cache,
so the original Spark cluster does not need recreation. With Bronze data ready:

```powershell
docker compose --env-file $envFile -f $compose build spark
docker compose --env-file $envFile -f $compose run --rm spark silver_spans --hive-metastore-uri thrift://lakehouse-metastore:9083
docker compose --env-file $envFile -f $compose run --rm spark silver_service_calls --hive-metastore-uri thrift://lakehouse-metastore:9083
docker compose --env-file $envFile -f $compose run --rm spark gold_red_metrics --hive-metastore-uri thrift://lakehouse-metastore:9083
```

The CLI flags also work with `spark/submit.sh` in an existing cluster that mounts
this feature version of `spark`. A container mounting `develop` lacks those flags.
Omitting the flag leaves registration disabled. A non-empty URI must exactly equal
`thrift://lakehouse-metastore:9083`; other endpoints, including the original Hive 4
service, fail before Hudi storage access. No unsupported-endpoint override is provided. New synced tables use Hudi table
version 6 / timeline layout 1, understood by Trino 470. Existing tables retain
their version and cannot auto-upgrade through these writers. Registration of
an existing layout 2 table fails before writing: choose a fresh output and
backfill it explicitly; this feature does not downgrade existing data.

| SQL table | Default MinIO path | Type | Key | Precombine |
|---|---|---|---|---|
| `hudi.silver.spans` | `s3a://silver/spans` | MoR, read optimized | trace_id, span_id | end_ts |
| `hudi.silver.service_calls` | `s3a://silver/service_calls` | MoR, read optimized | trace_id, span_id | end_ts |
| `hudi.gold.red_metrics` | `s3a://gold/red_metrics` | CoW | service, minute | computed_at |

All three use the string `date` partition (`yyyy-MM-dd`) with Hive-style paths.
Hive Sync registers database, schema, canonical table name and date partitions.
Silver uses the canonical name without an `_ro` suffix and does not expose `_rt`
tables for Trino. Hudi's internal `_hoodie_*` columns are also present.

| Table | Application columns and types |
|---|---|
| spans | trace_id, span_id, parent_span_id, service, operation, kind, status_code, date: string; start_ts, end_ts, ingest_ts: timestamp; duration_ms: double; http_status: int; attributes: map<string,string> |
| service_calls | trace_id, span_id, caller, callee, operation, date: string; start_ts, end_ts: timestamp; duration_ms, server_duration_ms, overhead_ms: double; is_error: boolean |
| red_metrics | service, date: string; minute, computed_at: timestamp; request_count, error_count: bigint; request_rate, error_rate, p50_ms, p95_ms, p99_ms: double |

## Verify actual Trino data

```powershell
docker compose --env-file $envFile -f $compose exec trino trino
```

```sql
SHOW TABLES FROM hudi.silver;
SHOW TABLES FROM hudi.gold;
SELECT trace_id, span_id, service, duration_ms, date FROM hudi.silver.spans LIMIT 10;
SELECT trace_id, caller, callee, duration_ms, date FROM hudi.silver.service_calls LIMIT 10;
SELECT service, minute, request_count, error_rate, p95_ms, date FROM hudi.gold.red_metrics LIMIT 10;
SELECT date, count(*) FROM hudi.silver.spans GROUP BY date;
SELECT trace_id, span_id, count(*) FROM hudi.silver.spans
GROUP BY trace_id, span_id HAVING count(*) > 1;
```

A populated pipeline must return rows from all three tables, and no duplicate
Silver keys after identical batch replays. `SHOW SCHEMAS` alone is insufficient.

## MoR freshness and compaction

Trino reads base Parquet files only. Spark Hudi snapshot reads merge base files
and logs. Initial inserts/new partitions can be visible immediately; subsequent
MoR log updates become visible in Trino **after compaction**. Gold uses the Spark
snapshot and can therefore reflect updates before Silver's Trino view does.

Run with a Hudi-enabled Spark session (substitute the actual output path):

```python
spark.sql("CALL run_compaction(op => 'schedule', path => 's3a://silver/spans', options => 'hoodie.compact.inline.max.delta.commits=1,hoodie.write.table.version=6,hoodie.write.auto.upgrade=false')").show()
spark.sql("CALL run_compaction(op => 'run', path => 's3a://silver/spans', options => 'hoodie.write.table.version=6,hoodie.write.auto.upgrade=false')").show()
spark.sql("CALL run_compaction(op => 'schedule', path => 's3a://silver/service_calls', options => 'hoodie.compact.inline.max.delta.commits=1,hoodie.write.table.version=6,hoodie.write.auto.upgrade=false')").show()
spark.sql("CALL run_compaction(op => 'run', path => 's3a://silver/service_calls', options => 'hoodie.write.table.version=6,hoodie.write.auto.upgrade=false')").show()
```

Both Silver tables need compaction for freshness. The [Airflow maintenance DAG](../airflow/README.md#spark-jobs-from-the-scheduler)
schedules compaction and cleaning for `silver.spans`. The commands above also cover
`silver.service_calls`.
Partition metadata is synced on writes. A sync failure can follow a successful
Hudi commit, so inspect the table before retrying; do not delete its data.

## Reproduce the isolated integration test

The committed Compose stack and Spark image are sufficient; no manually created
containers, pre-existing dependency cache, external scripts or temporary files
are required. Build `spark` using the command above. On a fresh disposable
metastore, use one unique run ID for all phases. The harness registers canonical
names there and writes synthetic rows only to `lakehouse_test_<RunId>` prefixes.
Do not run it against a catalog already holding pipeline tables.

```powershell
./lakehouse/compatibility/run-spark.ps1 -EnvFile .env -RuntimeName lakehouse-initial-unique -RunId unique1 -Phase initial
docker wait lakehouse-initial-unique
docker logs lakehouse-initial-unique
# Proceed only after container exit code 0 and PHASE_PASSED:
./lakehouse/compatibility/run-spark.ps1 -EnvFile .env -RuntimeName lakehouse-update-unique -RunId unique1 -Phase update
./lakehouse/compatibility/run-spark.ps1 -EnvFile .env -RuntimeName lakehouse-finish-unique -RunId unique1 -Phase finish
```

Wait for each phase before starting the next. The launcher obtains networking,
credentials, source mounts and its persistent Ivy cache from committed Compose.
Use `-ProjectName` to select an existing isolated test project. Maven packages
are downloaded at the pinned versions when that project's cache is empty.

Without PowerShell, run each phase directly using Docker Compose (replace the
last argument with `update`, then `finish`, waiting for success each time):

```bash
docker compose --env-file .env -f lakehouse/compose.hive3.yml run --rm --no-deps \
  --entrypoint /opt/spark/bin/spark-submit \
  -e LAKEHOUSE_RUN_ID=unique1 -e HIVE_METASTORE_URI=thrift://lakehouse-metastore:9083 \
  spark --master 'local[2]' --driver-memory 1g \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.jars.ivy=/tmp/.ivy2 /opt/tracelake/spark/tests/lakehouse_integration.py initial
```
`initial` uses existing OTLP flattening/validation/deduplication and the existing
call-pairing and RED transformations. `update` modifies existing records and adds
a second date partition. `finish` repeats the same data, asserts stable record
counts, then compacts both Silver tables and compares snapshot/read-optimized
values. Run the Trino SQL above before and after compaction as well.

Unit checks: `PYTHONPATH=spark pytest -q spark/tests` with repository-pinned test
dependencies. Changed Python files must also pass Ruff 0.9.6 lint and formatting.
Synthetic telemetry dates are fixed; select that date range when exploring it.
