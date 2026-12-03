# Hive Sync compatibility probe — 2026-12-03

Status: Hive 4.0.1 is blocked; the isolated Hive 3.1.3 solution passed. The first experiment below records the original failure; the successful delivery evidence follows.

## Runtime

- Built the current develop Spark Dockerfile as tracelake-spark:3.5.5.
- Spark 3.5.5; Scala 2.12.18; OpenJDK 17.0.14.
- NumPy 1.26.4; pandas 2.2.3, verified inside the test container.
- Maven coordinates: org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,
  org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,
  org.apache.hadoop:hadoop-aws:3.3.4.
- Existing MinIO, PostgreSQL, Hive Metastore and Trino containers were started;
  their storage volumes were preserved. All four reported healthy.

## Isolated probe

Script: spark/tests/hive_sync_probe.py (set PROBE_NAME to a unique identifier).
Container: tracelake-hive-probe-20261203011346.
Output: s3a://silver/hive_sync_probe_20261203011346.
Hive target: default.hive_sync_probe_20261203011346.
Mode: MERGE_ON_READ, Hudi table version 6, read-optimized registration without _ro suffix.
Spark used local[2]; no standalone master/worker recreation was needed.

The write committed to MinIO, then failed in HiveSyncTool while checking table existence:

```text
org.apache.hudi.exception.HoodieMetaSyncException: Could not sync using the meta sync class org.apache.hudi.hive.HiveSyncTool
Caused by: org.apache.hudi.hive.HoodieHiveSyncException: Failed to check if table exists hive_sync_probe_20261203011346
Caused by: org.apache.thrift.TApplicationException: Invalid method name: 'get_table'
PROBE_HUDI_ROW_COUNT 1
```

The row count was read back with Spark's Hudi snapshot reader after the sync failure.
The container exited 1, with OOMKilled=false. This is a registration failure after
successful storage commit. A retry must account for already committed Hudi data.

Trino SHOW SCHEMAS FROM hudi returned default and information_schema before the probe.
No successful Trino SELECT, repeated-write or compaction verification is claimed.

Full logs are retained outside the repository and are not required for reproduction.
(Full logs retained outside the repository; not needed for reproduction.)

Upstream matching report: https://github.com/apache/hudi/issues/18671

## Follow-up experiment (approved and completed)

Test Hive Metastore 3.1.3 in parallel, using a fresh PostgreSQL metadata volume and
an isolated Trino runtime pointing at that metastore. Keep Spark, Hudi, Trino,
PostgreSQL and all existing service versions and storage volumes unchanged.
Do not point Hive 3 at the existing Hive 4 metadata database.
Only adopt the alternative after real Hive Sync and Trino row queries pass.

The feature was subsequently integrated with develop 099b8cf, preserving the existing implementation and backup. The results below supersede the pending compatibility decision.


## Hive 3.1.3 results: PASS

The official `apache/hive:3.1.3` image was downloaded with approval. Its first
registration attempt exposed a missing server classpath entry:

```text
MetaException: ClassNotFoundException: Class org.apache.hadoop.fs.s3a.S3AFileSystem not found
```

No dependency-version change was needed: the image already ships
`hadoop-aws-3.1.0.jar` and `aws-java-sdk-bundle-1.11.271.jar`. Enabling those
bundled jars and providing MinIO settings in Hive configuration fixed registration.
The pinned PostgreSQL JDBC driver remains 42.7.5.

The isolated PostgreSQL database initialized successfully using
`hive-schema-3.1.0.postgres.sql`; both schematool and the VERSION row reported
3.1.0, the schema used by Hive 3.1.3. The final delivery wrapper also passed
schema, sequence, table, DFS-location and NULL-column validation. Its normal
restart validated the existing schema without reinitialization.

### Synthetic data and repeated writes

Run ID: `20261203a`. Only these isolated paths were written:

- `s3a://silver/lakehouse_test_20261203a/spans`
- `s3a://silver/lakehouse_test_20261203a/service_calls`
- `s3a://gold/lakehouse_test_20261203a/red_metrics`

Existing OTLP flattening, validation, deduplication, CLIENT/SERVER pairing and
RED aggregation functions were used directly.

| Phase | spans | service_calls | red_metrics | Result |
|---|---:|---:|---:|---|
| Initial inserts | 2 | 1 | 1 | PASS |
| Update existing keys + second date | 4 | 2 | 2 | PASS |
| Identical replay | 4 | 2 | 2 | PASS |
| Replay + registration through delivered Compose metastore | 4 | 2 | 2 | PASS |

For both Silver tables, the original record's duration changed from 100 ms to
200 ms in Spark snapshot reads while Spark read-optimized and Trino retained
100 ms. New-partition rows were visible immediately. Gold CoW showed updated
180 ms server latency before Silver compaction.

### Compaction

The first SQL compaction attempt rejected table version SIX against default
writer version EIGHT. The procedure must receive the same compatibility settings
as the writer: `hoodie.write.table.version=6,hoodie.write.auto.upgrade=false`.
Scheduling also used `hoodie.compact.inline.max.delta.commits=1` for the small test.
With these explicit options, both Silver compactions completed; snapshot and
read-optimized reads both returned 200 ms. The compact phase exited 0.

### Final delivered stack

Compose project: `tracelake-lakehouse-review`, from `lakehouse/compose.hive3.yml`.
The delivered image `tracelake/hive-metastore:3.1.3` writes escaped private XML,
enables the bundled S3A jars, and validates the schema before serving. Its fresh
volume is `tracelake-lakehouse-review_hive3-db`. Original Hive 4 storage was never
attached. The final replay registered all three tables in this delivered stack.

Actual Trino output through `tracelake-lakehouse-review-trino-1`:

```text
SHOW TABLES FROM hudi.silver
service_calls
spans

SHOW TABLES FROM hudi.gold
red_metrics

SELECT trace_id, span_id, duration_ms, date FROM hudi.silver.spans ORDER BY date, span_id
trace0,client,200.0,2026-12-03
trace0,server,180.0,2026-12-03
trace1,client,200.0,2026-12-04
trace1,server,180.0,2026-12-04

SELECT trace_id, caller, callee, duration_ms, date FROM hudi.silver.service_calls ORDER BY date
trace0,orders,payments,200.0,2026-12-03
trace1,orders,payments,200.0,2026-12-04

SELECT service, request_count, p50_ms, date FROM hudi.gold.red_metrics ORDER BY date
payments,1,180.0,2026-12-03
payments,1,180.0,2026-12-04
```

Direct PostgreSQL metadata inspection confirmed exactly these partitions:

```text
gold|red_metrics|date=2026-12-03
gold|red_metrics|date=2026-12-04
silver|service_calls|date=2026-12-03
silver|service_calls|date=2026-12-04
silver|spans|date=2026-12-03
silver|spans|date=2026-12-04
```

### Automated checks and limits

- Spark unit suite: **18 passed**, final run in 63.24 seconds.
- Repository-wide Ruff 0.9.6 lint: passed.
- Repository-wide Ruff formatting: passed, 28 files formatted correctly.
- Final optional Compose configuration: `config --quiet` passed.
- Delivered Hive image build, fresh schema initialization, validation and healthy startup: passed.
- Initial/update/repeat/compaction/delivery phases preserve table version 6.
- Existing main Compose and dependency versions outside the opt-in Hive 3 image remain unchanged.

The test uses synthetic data and local-mode Spark. Full Kafka ingestion, scheduled
Airflow compaction and Grafana configuration are outside this delivery. Trino
must target the compatible catalog (port 8084 in the delivered Compose stack).
Silver freshness requires compaction of logged updates. The default Hive 4
catalog remains incompatible with this Hudi writer.

Full runtime/test logs are preserved beside the original backup. See
[lakehouse.md](lakehouse.md) for deployment, columns and reproducible commands.

Final Trino total/distinct-key counts were 4/4 for spans, 2/2 for service_calls, and 2/2 for red_metrics: no duplicate keys.

## Final delivery review

The latest fetched `origin/develop` is `099b8cf` and is an ancestor of this feature;
no develop merge or conflict resolution is required. The original three commits
are limited to Storage/Lakehouse code, tests, deployment and documentation.

The delivery review removed workstation-specific paths and changed the test
launcher to use `lakehouse/compose.hive3.yml` and a caller-provided ignored `.env`.
Its default cache belongs to the Compose project and can start empty. It no
longer inspects manually named containers or requires the original experiment's
cache/configuration. Cross-platform direct Compose commands are documented.

The supported URI is deliberately fail-closed: only
`thrift://lakehouse-metastore:9083` is accepted when sync is enabled. The original
Hive 4 endpoint and unknown endpoints are rejected before Hudi filesystem access.
The original Hive 4 Compose configuration remains unchanged.

Focused regressions and the complete Spark suite: **20 passed in 47.41 seconds**.
Repository-wide Ruff lint and format checks passed. Existing transformation
functions and dashboard/report SQL contracts remain unchanged.

Portable launcher verification: `tracelake-delivery-review-20261203` used the
committed Compose Spark service with a newly created, empty project-managed
`tracelake-lakehouse-review_spark-ivy` volume. All pinned Maven dependencies
were downloaded without the experiment cache. The three-table replay exited 0:
spans 4, service_calls 2, red_metrics 2; both Silver snapshot/read-optimized
values remained 200 ms. No manually named MinIO inspection or temporary
configuration was used. Active runtime-secret checks against all three original
milestone commits and final delivery files found zero matches. No generated
data or log artifacts are part of the source diff.
