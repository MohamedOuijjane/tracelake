# Canonical Lakehouse deployment

Use the repository root Compose file. It supplies one Hive Metastore 3.1.3,
one metadata PostgreSQL and one Trino 470 through `make up-full`.
Do not launch `lakehouse/compose.hive3.yml` alongside it; that file is a legacy
compatibility-test stack, not the team deployment. Stop any previously launched
test stacks after checking their ownership and active work; preserve their volumes.

Run only one canonical Hive/Trino deployment on the shared `tracelake` network.
A different Compose project name alone does not isolate the default service DNS
aliases or published ports. Test fresh metadata with a separate database and the
one-shot initializer, not a second long-running Hive/Trino deployment.

For a fresh catalog with existing canonical Hudi data, use the
[metadata-only registration workflow](lakehouse-registration.md). It avoids
replaying writers or initializing/backfilling existing outputs.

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
mechanism. Check the actual DAG pause state in an existing Airflow database;
the paused-at-creation default does not pause an already enabled DAG. `max_active_runs=1` only serializes DAG runs, not pipeline writers.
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


## Recorded validation ? 2026-12-03

Validated the root Compose Lakehouse services with a distinct test project name
to preserve the original containers, reusing existing canonical Kafka/MinIO.
No extra Compose file or alternate catalog was used. The original Hive 4 metadata
volume was never mounted. A clean-checkout full-stack launch remains untested.

- 65 Spark/unit tests passed; Ruff 0.9.6 lint and format checks passed across 40
  Python files; shell syntax and root Compose contract/config checks passed.
- Secure Hive image rebuilt. Fresh schema initialization passed; repeated init
  on the populated Hive 3 schema skipped initialization and validated successfully.
  A disposable simulated Hive 4 schema was rejected before initialization.
- Original Bronze had 20 SERVER-only messages and no matching calls. Replayed
  the team's 200 recorded collector messages through canonical `otel.traces` and
  resumed the original Bronze streaming checkpoint: 220 readable Bronze rows.
- Trino on host 8082 returned `silver.spans=350`, `silver.service_calls=64`,
  `gold.red_metrics=6`; both `SHOW TABLES` queries succeeded. No duplicate span
  keys were returned. Actual metastore locations were the three canonical paths;
  registered partition counts were spans=2, service_calls=1, red_metrics=2.
- Both Silver tables compacted manually with cleaning/archival disabled. All
  counts matched Spark snapshots afterward. This run did not assert a changed
  value becoming visible after compaction; earlier isolated compatibility tests
  cover that behavior. All physical table properties remained version 6/layout 1.
- Final root Compose restart/init/wait sequence passed. PostgreSQL, Hive and
  Trino were healthy; the same SQL counts and partition visibility survived.
- Host RAM was approximately 16 GB; Docker allocation was 7.68 GiB. Individual
  validation Spark processes stayed below their 2.44 GiB cap without OOM. This
  establishes subset validation, not memory safety for the full demo.

Only the healthy canonical Trino interface (`http://localhost:8082`) was opened.
Grafana, Airflow and Kafka UI were not running; another Java process occupied
host port 8080. It was left untouched. Two verified TraceLake test Trinos were
stopped to free memory; their containers and volumes were preserved.

An initial ordinary batch append left Parquet files outside Bronze's streaming
manifest. They were retained, not deleted. The corrected checkpoint resume
committed the recorded messages through the stream; Spark reads 220 rows.
Do not treat raw object counts as Bronze row counts or remove unreferenced files
without a separate reviewed cleanup plan. No generated data or logs are committed.

Remaining team acceptance: agree the demo RAM/port budget; validate live collector,
Grafana and Airflow together; agree PR #78 locking, both Silver tables and cleaning
policy before enabling maintenance. PRs #76/#77 also query `gold.anomalies`,
`gold.slo` and `gold.dependency_graph`, which are absent from this fresh catalog.
Their producers/registration require Ali and Ilyas to coordinate; this change
preserves those SQL contracts and does not invent replacement tables. Remote CI
has not run for this unpublished branch.


## Hive3 bootstrap DNS collision and safe recovery ? 2026-12-04

The observed `BUCKETING_COLS already exists` failure was a wrong-server connection,
not duplicate DDL or an old schema in the new canonical volume. The canonical and
previous validation PostgreSQL containers both advertised `hive-metastore-db` on
the same shared network. The canonical database had zero public tables; the
validation database had 74. The duplicate-table error was recorded in the
**validation PostgreSQL log**, not the canonical PostgreSQL log.

The actual failed image's `hive-schema-3.1.0.postgres.sql` contains one CREATE for
BUCKETING_COLS (its first CREATE TABLE) and explicitly selects public. The shipped
HiveSchemaTool bytecode contains `!autocommit on`, matching the
[Hive 3.1.3 schema runner](https://github.com/apache/hive/blob/rel/release-3.1.3/beeline/src/java/org/apache/hive/beeline/HiveSchemaTool.java).
The read-only guard and schema runner open separate JDBC connections. An ambiguous
Docker hostname allowed the guard to observe an empty database and DDL to reach
the already-initialized other server. No transaction rollback is needed to explain
why the inspected canonical database stayed empty.

Root Compose now advertises `${COMPOSE_PROJECT_NAME}-hive3-metastore-db` only on
its database service, and both initializer and server use that exact project-scoped
host. Default startup resolves `tracelake-hive3-metastore-db`; `-p` produces a
different alias. Service names, credentials, schema guards, metadata volumes,
Trino endpoint/port and consumer configuration are unchanged.

For safe recovery:

1. Identify the exact old test containers, inspect active work and stop only the
   verified idle test deployment that owns the colliding DNS aliases/port 8082.
   Keep its containers and volumes. Do not run `down -v`, `volume rm` or any SQL DROP.
2. From this checkout with the same existing environment file, apply the metadata
   service configuration: `docker compose --env-file .env --profile full up -d hive-metastore-db`.
3. Run `docker compose --env-file .env --profile full run --no-deps hive-metastore-init initialize`.
   The guard initializes only an empty public schema or validates an existing
   compatible schema. On partial/incompatible metadata or connection errors, stop
   and investigate; do not reset or edit VERSION to bypass validation.
4. Resume normal `make up-full`, or the equivalent root Compose startup with
   `--env-file` pointing at the existing valid file. An empty fresh metastore needs
   the metadata-only registration workflow linked above before querying existing
   Hudi tables; do not overwrite or downgrade their stored data.

An isolated fresh database in the canonical Hive3 PostgreSQL is used for the
regression; no second metastore/Trino service is needed. The three real Compose
regressions can run independently of Spark with:

```bash
python spark/tests/test_hive_metastore_routing.py -v
```

They verify both default and overridden project interpolation, unique metadata
routing, preserved Hive3 storage selection and the unchanged published Trino port.


Validation of this routing fix:

- With the old validation PostgreSQL still running on the shared network, a fresh
  isolated database in the canonical Hive3 PostgreSQL initialized successfully:
  74 public tables, schema version 3.1.0. Repeating initialization validated without
  re-running DDL. No additional PostgreSQL/Hive/Trino stack was created.
- Separate partial and incompatible test databases were rejected; their sentinel
  row and simulated 4.0.0 VERSION remained unchanged. Test databases were retained.
- After verifying zero active Trino queries, only the three identified previous
  validation containers were stopped. Their containers and volumes were retained.
- Canonical initialization then succeeded on the previously empty `metastore_db`.
  A dependency-ordered stop/start of canonical PostgreSQL, Hive and Trino passed;
  all three services were healthy and the same 74-table schema persisted.
- Before and after restart, canonical Trino on 8082 returned SELECT 1 = 1,
  SHOW SCHEMAS FROM hudi = default/information_schema, and no tables in default.
  This confirms the fresh catalog, not the old validation catalog, was queried.
  Existing Hudi files remain in MinIO and need normal Hive Sync registration;
  the earlier 350/64/6 SQL evidence does not describe this new empty catalog.
- 139 Spark tests passed. Three Docker-CLI routing tests were skipped inside the
  test container and passed separately on the host. Ruff 0.9.6 lint and formatting
  passed across 42 Python files; root Compose configuration validation passed.

The canonical Lakehouse is ready for team integration testing of registration and
pipeline/consumer flows. This fix does not establish full-demo acceptance or
perform any Hudi writes, data backfill, schema reset or destructive cleanup.
