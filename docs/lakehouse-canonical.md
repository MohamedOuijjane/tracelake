# Canonical Lakehouse deployment

Use the repository root Compose file. It supplies one Hive Metastore 3.1.3,
one metadata PostgreSQL and one Trino 470 through `make up-full`.
Do not launch `lakehouse/compose.hive3.yml` alongside it; that file is a legacy
compatibility-test stack, not the team deployment. Stop any previously launched
test stacks after checking their ownership and active work; preserve their volumes.

## Bash-first startup

From a clean checkout with Docker Compose v2, Bash and Make available:

```bash
cp -n .env.example .env
# Set the existing local credentials in .env; never commit it.
make up-full
docker compose --profile full ps
docker compose --profile full logs hive-metastore-init
make bronze
# Optional recorded collector traffic, only when no live demo producer is active:
# cat kafka/samples/otel-traces-sample.jsonl | docker compose --profile full exec -T kafka \
#   /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic otel.traces
# In another terminal, start the existing continuous Silver/Gold pipeline:
docker compose --profile full exec spark-master \
  bash /opt/tracelake/spark/submit.sh pipeline_loop
```

Do not run the initialization command below against an established pipeline.
For existing compatible tables, verify them without writing:

```bash
docker compose --profile full exec spark-master \
  bash /opt/tracelake/spark/submit.sh lakehouse_verify
```

Only after Bronze has telemetry, all three canonical output prefixes are absent,
and no writer/maintenance job is running, initialize and verify new outputs:

```bash
docker compose --profile full exec spark-master \
  bash /opt/tracelake/spark/submit.sh lakehouse_verify --initialize-empty-outputs
```

Bronze may have a `_spark_metadata` manifest. Ingest through the existing stream
and checkpoint; ordinary batch Parquet appends are not added to that manifest
and will not appear in Spark reads. Never delete or manually edit the manifest.

This explicit initializer refuses *any* existing output prefix, replays existing
canonical Bronze through the unchanged writers, and never changes Bronze.
Partial failures retain all written data. Inspect and resume through the normal
writers after fixing the cause; the initializer will deliberately refuse a retry.
It is a validation tool, not a scheduler or a cross-process writer lock.

`submit.sh` enables Hive Sync for `pipeline_loop`, `silver_spans`,
`silver_service_calls` and `gold_red_metrics`. Direct Python entrypoints retain
explicit opt-in semantics; use the supported submission script in deployment.
New synced tables use Hudi version 6/layout 1 with automatic upgrades disabled.
Existing incompatible layouts and nonempty outputs without Hudi metadata fail
before writer output changes. Existing table versions are preserved.

## Endpoints and contracts

| Consumer | Endpoint |
| --- | --- |
| Grafana / Airflow / Docker SQL clients | `http://trino:8080` |
| Host Trino UI / SQL API | `http://localhost:8082` |
| Hive Sync / Trino metastore | `thrift://hive-metastore:9083` |
| MinIO | `http://minio:9000` |

Grafana datasource UID `trino`, Airflow connection IDs and catalog `hudi` remain
unchanged. No Ali dashboards, connections or DAGs are modified.
Canonical paths remain `s3a://bronze/otel_traces`, `s3a://silver/spans`,
`s3a://silver/service_calls` and `s3a://gold/red_metrics`.

```bash
docker compose --profile full exec trino trino --execute 'SHOW TABLES FROM hudi.silver'
docker compose --profile full exec trino trino --execute 'SHOW TABLES FROM hudi.gold'
for table in silver.spans silver.service_calls gold.red_metrics; do
  docker compose --profile full exec -T trino trino \
    --execute "SELECT count(*) FROM hudi.$table"
done
```

## Metadata safety and recovery

The old `hive-metastore-db-data` volume is retained but not mounted. Hive 3 uses
`hive3-metastore-db-data`; never substitute the Hive 4 volume or database.
Credentials retain the existing `.env` names. Hive 4 was incompatible with
Hudi's legacy Thrift call: `Invalid method name: get_table`.

The one-shot `hive-metastore-init` checks the database through the already-pinned
PostgreSQL JDBC driver. It initializes only an empty public schema. Existing
schemas must report Hive schema version 3.1.0 (the schema shipped with Hive 3.1.3)
and pass `schematool -validate`. Authentication/network failures, arbitrary
schemas and Hive 4 schemas fail closed. Normal restarts validate without
initialization. If initialization is interrupted, keep the volume and inspect it;
never automatically drop, reinitialize or upgrade a partial schema.
The image retains HTTPS-only verified downloads, non-root Hive execution and
private generated credential files. Its obsolete bundled JDBC driver is removed
so it cannot shadow the repository-pinned 42.7.5 driver.

## Existing incompatible Hudi tables

No automatic migration is performed. Stop writers and maintenance by agreement,
record each table's version/layout/location, and preserve source data and metadata.
Read the original table with the pinned Spark/Hudi reader, then write a full copy
to a **new** approved prefix using version 6 and upgrades disabled; register it
under a distinct validation schema. Compare counts, keys, partitions, aggregates
and Trino visibility. Preserve the source. Switching canonical names or paths,
copying into an occupied destination, and retiring old metadata require explicit
team approval. Do not edit hoodie.properties or downgrade a table in place.

## Maintenance and demo limits

No second compaction scheduler is introduced. Silver tables expose read-optimized
base files: updates in MoR logs need compaction before Trino sees them. Keep
maintenance paused until Ali's PR #78 and the writers share a serialization
mechanism. `max_active_runs=1` only serializes DAG runs, not pipeline writers.
PR #78 currently covers spans only and also cleans old files; service-calls
coverage, locking and retention require agreement before enabling it. For manual maintenance, first stop all writers and confirm no maintenance run
is active. In a Hudi-enabled Spark session, preserve the existing table format
and metadata setting, and disable cleaning/archival during validation:

```python
for table in ("spans", "service_calls"):
    path = f"s3a://silver/{table}"
    # The canonical writers create version-6 tables with metadata enabled.
    # Inspect the existing table before using these settings on any other output.
    options = (
        "hoodie.write.table.version=6,hoodie.write.auto.upgrade=false,"
        "hoodie.metadata.enable=true,hoodie.compact.inline.max.delta.commits=1,"
        "hoodie.clean.automatic=false,hoodie.archive.automatic=false"
    )
    for op in ("execute", "scheduleandexecute"):
        spark.sql(f"CALL run_compaction(op => '{op}', path => '{path}', "
                  f"options => '{options}')").collect()
```

Resume pending compaction first. Pending non-compaction writes require recovery
before maintenance; never remove timeline files to bypass a failure. Verify the
Trino counts and version/layout again before resuming writers. Do not run a separate periodic compactor alongside the DAG.

The full deployment has substantial concurrent JVM memory demand. An 8 GiB Docker
allocation is not a full-demo acceptance environment. Verify Docker's allocation,
reserve host memory on a 16 GB machine, and measure `docker stats` under actual
collector/Bronze/pipeline/Airflow traffic. Do not reduce the recent Spark driver,
worker or Hudi classpath fixes to force a passing smoke test. Check host ports
3000, 8080, 8081, 8082, 8083, 8085, 9000, 9001 and 9094 before startup; do not kill
unverified port owners.
