# Register existing Hudi tables without rewriting data

Use this after creating fresh Hive3 metadata when the canonical Hudi files already
exist. This is not initialization, backfill, a writer, compaction or a scheduler.
It targets only `silver.spans`, `silver.service_calls` and `gold.red_metrics` at
`s3a://silver/spans`, `s3a://silver/service_calls` and `s3a://gold/red_metrics`.

## Preconditions and commands (Bash)

Run from this repository checkout with the existing valid environment file,
canonical Hive3/Trino/MinIO healthy on network `tracelake`, and the repository's
`tracelake-spark:3.5.5` image built. Stop **all** Hudi writers and maintenance,
including externally submitted jobs and any enabled Airflow maintenance DAG.
Keep that exclusive window until verification completes. Do not start a parallel
Hive/Trino stack. `--writers-stopped` acknowledges the window; it is not a lock
against non-cooperating writers or other catalog administrators.

This one-shot Spark driver publishes no port, mounts only source code read-only,
and mounts no existing storage/cache volumes. Pinned Maven dependencies from the
existing `submit.sh` resolve inside its disposable container filesystem. The
existing Hive catalog is the only intended persistent metadata change.

```bash
ENV_FILE=.env  # Or the existing valid environment file used by root Compose.
register_hudi() {
  docker run --memory 2200m --network tracelake --env-file "$ENV_FILE" \
    -e PYTHONPATH=/opt/tracelake/spark -e SPARK_MASTER_URL='local[1]' \
    -e SPARK_DRIVER_IVY_DIR=/tmp/.ivy2 \
    -v "$PWD/spark:/opt/tracelake/spark:ro" --entrypoint bash \
    tracelake-spark:3.5.5 /opt/tracelake/spark/submit.sh lakehouse_register "$@"
}
register_hudi                           # Read-only preflight; review schema/partition plan.
register_hudi --apply --writers-stopped  # Hive metadata only.
register_hudi --apply --writers-stopped  # Safe repeated registration, same operator window.
```

No credentials, workstation paths or legacy test-cache volumes are required by
the workflow. Validation reused already-cached pinned jars through a read-only
mount and explicit Spark `--jars`; the normal command above uses repository
package resolution instead. No new dependency versions are introduced.

## Method and safeguards

The actual pinned bundle was inspected with `HiveSyncTool --help` and `javap`.
The workflow calls the supported Hudi 1.0.2
[`HiveSyncTool(Properties, Configuration, Option<HoodieTableMetaClient>)`](https://github.com/apache/hudi/blob/release-1.0.2/hudi-sync/hudi-hive-sync/src/main/java/org/apache/hudi/hive/HiveSyncTool.java)
and `syncHoodieTable()` API. Its last-synced commit markers are Hive table
properties, not changes to Hudi timeline files.

- Preflight **all three** tables before any Hive sync: existing properties must
  identify the correct table/type/keys, version 6, layout 1 and `date` partitioning.
  Missing/incompatible tables are refused, never initialized or downgraded.
- Read Hudi's logical active timeline. Layout 1 can retain physical requested/
  inflight files for completed transitions; do not delete those files. Any actual
  non-completed active instant blocks registration.
- Derive schema through the pinned Hudi reader and Hive schema conversion, and
  discover all existing partitions from storage. HMS mode uses only canonical
  `thrift://hive-metastore:9083`, including the read-only preflight clients.
- Silver uses strategy RO, canonical names without `_ro`/`_rt`, timestamp support
  and external Parquet input format. Gold retains its CoW schema/name.
- Full partition discovery avoids relying on stale last-sync markers. Automatic
  table recreation and ignored exceptions are disabled. Existing wrong paths,
  managed/realtime tables, incompatible schemas or conflicting partitions fail
  before sync instead of being replaced. Correct missing partitions may be added.
- Compare every table object's path/size/modification time and the raw Hudi
  properties hash before/after each run; reject changes. No writer, data SQL,
  timeline edit, maintenance, Hudi property update or data cleanup is invoked.

A mid-sync error can leave some Hive metadata registered. Fix the reported cause
and rerun in the exclusive window; do not reset Hudi or drop tables to bypass a
conflict. The operation is idempotent, not an atomic three-table transaction.

## Verification

Use the unchanged host endpoint `http://localhost:8082`, or canonical Docker
endpoint `trino:8080`. From the root Compose checkout:

```bash
docker compose --env-file "$ENV_FILE" --profile full exec trino trino
```

```sql
SHOW TABLES FROM hudi.silver;
SHOW TABLES FROM hudi.gold;
SELECT count(*) FROM hudi.silver.spans;
SELECT count(*) FROM hudi.silver.service_calls;
SELECT count(*) FROM hudi.gold.red_metrics;
DESCRIBE hudi.silver.spans;
DESCRIBE hudi.silver.service_calls;
DESCRIBE hudi.gold.red_metrics;
SELECT trace_id, span_id, service, duration_ms FROM hudi.silver.spans LIMIT 1;
SELECT caller, callee, duration_ms FROM hudi.silver.service_calls LIMIT 1;
SELECT service, minute, request_count, p95_ms FROM hudi.gold.red_metrics LIMIT 1;
```

Silver reads are read optimized: uncompacted log updates can remain invisible.
This workflow does not compact them. Coordinate normal maintenance separately.
No Bronze/checkpoints, credentials, Compose services or consumer contracts change.


## Verified result ? 2026-12-05

| Canonical table | Trino rows | Registered partitions | Unchanged Hudi objects |
| --- | ---: | ---: | ---: |
| silver.spans | 350 | 2 | 68 |
| silver.service_calls | 64 | 1 | 40 |
| gold.red_metrics | 6 | 2 | 48 |

Read-only preflight and two successful apply runs used only the existing pinned
runtime and canonical Hive3/Trino. All 156 object inventories and Hudi property
hashes remained identical across runs; all tables stayed version 6/layout 1.
Metastore table IDs 1/2/3 and all five partition IDs were unchanged on repeat.
All schemas, external/read-optimized input formats and exact partition locations
matched the stored schema/path plan. No `_ro`/`_rt` aliases were created.

Both SHOW TABLES queries, all counts, DESCRIBE, date-partition counts and sample
queries passed on canonical Trino. Samples included orders spans at 147 ms,
gateway-to-orders calls at 251.156642 ms, and an orders RED row with 20 requests.
No duplicate span keys were returned. No Hudi writer/maintenance job ran, and no
Bronze, checkpoint, existing cache volume, Compose service or credential changed.

Focused tests: 27 passed. Full Spark regression: 166 passed, with three Docker-CLI
Compose cases skipped in the test container and passed separately on the host.
Ruff 0.9.6 lint/format passed across all 46 Python files. Full streaming, Grafana
and Airflow integration are outside this metadata-only validation; no remote CI
has run for this unpublished feature branch.
