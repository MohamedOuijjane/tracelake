# Lakehouse MVP: Hive Sync and Trino

The opt-in Hive 3.1.3 stack supports Hudi 1.0.2 Hive Sync with Spark 3.5.5
and Trino 470. The original main Compose Hive 4.0.1 service remains unchanged.
Hive 4 rejects this writer's legacy `get_table` Thrift call after the data commit.
See [recorded compatibility results](hive-sync-compatibility-test.md).

## Start the compatible catalog

Run from the feature worktree root. Supply your existing `.env` through
`--env-file`; the example uses the main checkout's file without copying secrets.
MinIO and its initialized buckets must already be running on network `tracelake`.
The opt-in stack creates its own PostgreSQL volume, `tracelake-lakehouse_hive3-db`.
Never point it at the Hive 4 metadata database. The verified local stack uses
project `tracelake-lakehouse-review`; add `-p tracelake-lakehouse-review` to reuse
that running stack on this workstation. Run one compatible catalog stack on
the shared network.

```powershell
$envFile = 'C:/Users/X-ONE/Desktop/tracelake/.env'
$compose = 'lakehouse/compose.hive3.yml'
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

Trino is available on port **8084**, with its own `hudi` catalog pointing at
`thrift://lakehouse-metastore:9083`. Existing Trino on port 8082 continues to
use the original catalog. Dashboard connections must use the compatible Trino
endpoint to see these registrations; this change does not modify Grafana or
Ali's existing SQL contracts.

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
Omitting the flag leaves registration disabled. New synced tables use Hudi table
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

Both Silver tables need compaction for freshness. The existing Airflow maintenance
DAG is a scheduling skeleton; automatic compaction is not delivered by this MVP.
Partition metadata is synced on writes. A sync failure can follow a successful
Hudi commit, so inspect the table before retrying; do not delete its data.

## Reproduce the isolated integration test

`lakehouse/compatibility/run-spark.ps1` launches a pinned local-mode Spark runtime,
using credentials from the existing MinIO container without printing them. It
mounts this feature worktree and retains Maven packages in a dedicated cache.
Use a fresh disposable metastore: the harness registers canonical names there,
and writes synthetic rows only under `s3a://silver/lakehouse_test_<RunId>/...`
and `s3a://gold/lakehouse_test_<RunId>/...`.

```powershell
$uri = 'thrift://lakehouse-metastore:9083'
./lakehouse/compatibility/run-spark.ps1 -RuntimeName lakehouse-initial-unique -RunId unique1 -MetastoreUri $uri -Phase initial
# Wait for exit 0 and PHASE_PASSED before each subsequent phase:
./lakehouse/compatibility/run-spark.ps1 -RuntimeName lakehouse-update-unique -RunId unique1 -MetastoreUri $uri -Phase update
./lakehouse/compatibility/run-spark.ps1 -RuntimeName lakehouse-finish-unique -RunId unique1 -MetastoreUri $uri -Phase finish
```

`initial` uses existing OTLP flattening/validation/deduplication and the existing
call-pairing and RED transformations. `update` modifies existing records and adds
a second date partition. `finish` repeats the same data, asserts stable record
counts, then compacts both Silver tables and compares snapshot/read-optimized
values. Run the Trino SQL above before and after compaction as well.

Unit checks: `PYTHONPATH=spark pytest -q spark/tests` with repository-pinned test
dependencies. Changed Python files must also pass Ruff 0.9.6 lint and formatting.
Synthetic telemetry dates are fixed; select that date range when exploring it.
