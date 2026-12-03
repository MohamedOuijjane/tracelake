# Hudi table design

All tables live on MinIO and are written by Spark with the `hudi-spark3.5-bundle_2.12:1.0.2` bundle. Trino reads them through the `hudi` catalog.

## Buckets

| Bucket | Content |
|---|---|
| `bronze` | Raw Kafka payloads as Parquet, partitioned by `date` and `hour` |
| `silver` | Cleaned, keyed Hudi tables |
| `gold` | Aggregates for dashboards and models |
| `checkpoints` | Spark Structured Streaming checkpoints |

## Silver

### `silver.spans`

| Setting | Value |
|---|---|
| Path | `s3a://silver/spans` |
| Type | Merge on Read |
| Record key | `trace_id`, `span_id` |
| Precombine | `end_ts` |
| Partition | `date` (from `start_ts`) |
| Key generator | `ComplexKeyGenerator` |
| Schema | [contracts/span.avsc](../../contracts/span.avsc) plus `end_ts`, `kind`, `date` |

MoR because spans arrive in many small batches and can be duplicated. See [ADR 0002](../../docs/adr/0002-hudi-merge-on-read-for-spans.md).

### `silver.service_calls`

One row per cross-service parent CLIENT span and child SERVER span pair. The join uses the trace ID and the child's parent span ID.

| Column | Type |
|---|---|
| `trace_id` | string |
| `span_id` | string (child SERVER span ID) |
| `caller` | string (parent span service) |
| `callee` | string (child span service) |
| `operation` | string |
| `start_ts`, `end_ts` | timestamp (SERVER span) |
| `duration_ms` | double (CLIENT span duration) |
| `server_duration_ms` | double (SERVER span duration) |
| `overhead_ms` | double (CLIENT duration minus SERVER duration) |
| `is_error` | boolean (SERVER span status is ERROR) |
| `date` | string, partition |

Type: MoR, key `trace_id` + child `span_id`, precombine `end_ts`.

### `silver.metrics`

Flattened OTLP metric points, schema [contracts/metric.avsc](../../contracts/metric.avsc). Type: MoR, key `service`, `metric_name`, `ts`, `attr_hash`, partition `date`.

## Gold

All Gold tables are Copy on Write: small, read heavy, rewritten per window.

### `gold.red_metrics`

| Column | Type | Notes |
|---|---|---|
| `service` | string | key |
| `minute` | timestamp | key, window start |
| `request_count` | long | |
| `request_rate` | double | requests per second |
| `error_count` | long | spans with status ERROR |
| `error_rate` | double | error_count / request_count |
| `p50_ms`, `p95_ms`, `p99_ms` | double | `percentile_approx` on server spans |
| `computed_at` | timestamp | precombine field |
| `date` | string | partition |

### `gold.slo`

Per service and SLO window (1 h, 6 h, 24 h, 30 d): target, good events, total events, error budget remaining, burn rate. Key `service`, `slo_name`, `window`, `window_end`.

### `gold.dependency_graph`

Per day: `caller`, `callee`, `call_count`, `error_rate`, `p95_ms`. Built from `silver.service_calls`. Key `date`, `caller`, `callee`.

## Register and query Silver and Gold

Use the tested [Hive 3 Lakehouse setup](../../docs/lakehouse.md) for Hudi Hive Sync. It runs alongside the original Hive 4 stack on a separate metadata volume and Trino port 8084.

The `full` and `demo` profiles include the PostgreSQL-backed Hive Metastore and
the [Trino Hudi catalog](../trino/catalog/hudi.properties). Spark's Silver and Gold
writers register the output table and its `date` partitions when passed
`--hive-metastore-uri`. Omit the option when running the writers in the
`core` profile or writing to a separate test path.

Check [Hive Sync compatibility](../hive-metastore/README.md#hive-sync-compatibility)
before running the writes with registration enabled. The default Hive 4.0.1
service exposes the catalog to Trino, but the current Spark/Hudi client
requires a metastore that accepts its legacy Thrift calls.

With a compatible metastore, a Spark runtime mounting this feature worktree, and Bronze data available, submit the three batch
jobs from the repository root:

```powershell
docker compose --profile full exec -T spark-master bash /opt/tracelake/spark/submit.sh silver_spans --hive-metastore-uri thrift://lakehouse-metastore:9083
docker compose --profile full exec -T spark-master bash /opt/tracelake/spark/submit.sh silver_service_calls --hive-metastore-uri thrift://lakehouse-metastore:9083

docker compose --profile full exec -T spark-master bash /opt/tracelake/spark/submit.sh gold_red_metrics --hive-metastore-uri thrift://lakehouse-metastore:9083
docker compose --env-file .env -f lakehouse/compose.hive3.yml exec trino trino
```

```sql
SHOW TABLES FROM hudi.silver;
SHOW TABLES FROM hudi.gold;

SELECT count(*) FROM hudi.silver.spans;
SELECT trace_id, span_id, count(*) AS copies
FROM hudi.silver.spans
GROUP BY trace_id, span_id
HAVING count(*) > 1;

SELECT service, minute, request_count, error_rate, p95_ms
FROM hudi.gold.red_metrics
ORDER BY minute DESC, service
LIMIT 10;
```

With input data, expect a positive Silver count, zero duplicate keys, and RED
rows for services with SERVER spans. Rerun Silver against the same Bronze data
and verify that the count and duplicate check stay stable.

Trino reads the read-optimized Merge-on-Read table under the name
`hudi.silver.spans` and `hudi.silver.service_calls`. Uncompacted log updates may appear first in Spark Hudi
snapshot reads. Gold computes RED from the Spark snapshot and exposes the
Copy-on-Write table as `hudi.gold.red_metrics`.

In MinIO at `http://localhost:9001`, look for Bronze Parquet files under
`bronze/otel_traces` and Hudi data and `.hoodie` metadata under
`silver/spans` and `gold/red_metrics`. In Grafana at `http://localhost:3000`,
open the RED Overview dashboard and select a time range that covers the
telemetry's event timestamps.
