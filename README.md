# tracelake

A real-time observability platform for microservices, demonstrated on a food delivery platform: it collects traces and metrics with OpenTelemetry,  streams them through Kafka, stores them in a Hudi lakehouse, detects performance anomalies with Spark, and shows service health in Grafana.

## Why

When a lunch order crosses five services and gets slow, the hard part is finding which service is responsible. Logs on each box tell part of the story. tracelake keeps every span, joins them into call paths, computes rate, errors and latency per service every minute, and flags the service whose behaviour changed. The goal is to answer "who slowed down, since when, and what calls it" from one dashboard.

## Architecture

```mermaid
flowchart LR
  subgraph apps[Microservices]
    gw[gateway<br/>Spring Cloud Gateway]
    ord[orders<br/>Spring Boot]
    rest[restaurants<br/>Go]
    pay[payments<br/>FastAPI]
    del[delivery<br/>FastAPI]
    pg[(postgres)]
  end
  k6[k6 loadgen] --> gw
  gw --> ord & rest & pay
  ord -->|1 check| rest
  ord -->|2 charge| pay
  ord -->|3 courier| del
  ord --> pg

  apps -- OTLP --> col[OTel Collector]
  col -- otlp_json --> kafka[(Kafka<br/>otel.traces / otel.metrics / otel.logs)]

  subgraph lake[Lakehouse on MinIO]
    bronze[(Bronze<br/>raw Parquet)]
    silver[(Silver<br/>Hudi MoR spans)]
    gold[(Gold<br/>RED, SLO, dependency graph)]
  end

  kafka -- Structured Streaming --> bronze
  bronze -- Spark --> silver
  silver -- Spark SQL --> gold
  gold -- MLlib KMeans --> alerts[(Kafka alerts)]
  gold --> trino[Trino] --> grafana[Grafana]
  airflow[Airflow] -. schedules .-> silver & gold
```

More detail in [docs/architecture.md](docs/architecture.md).

For the supported Hive/Trino deployment, use the [canonical Lakehouse guide](docs/lakehouse-canonical.md).

## Food delivery flow

The five services form a small food delivery platform. Placing an order through the gateway produces one trace that spans all five:

| Service | Language | Role |
|---|---|---|
| gateway | Java, Spring Cloud Gateway | Entry point: `/api/menu/{id}`, `/api/orders`, `/api/payments` |
| restaurants | Go | Menus, dish availability, preparation time |
| orders | Java, Spring Boot, Postgres | Calls restaurants, then payments, then delivery, stores the order |
| payments | Python, FastAPI | Charges the order, about 5% of charges are declined |
| delivery | Python, FastAPI | Assigns a courier and returns an ETA |

Every hop carries the W3C `traceparent` header. The caller emits a `CLIENT` span and the callee a `SERVER` span, and the span kind is kept in [contracts/span.avsc](contracts/span.avsc). The collector keys `otel.traces` messages by trace id, so one order stays in one partition.

```
make up-full
make order
```

## Features

- OpenTelemetry auto-instrumentation in Java, Python and Go services, configured only through env vars, with W3C trace context on every call.
- k6 load that imitates a lunch peak: quiet, ramp up, peak, ramp down.
- One OTel Collector that exports traces, metrics and logs to Kafka as OTLP JSON.
- Bronze ingestion with Spark Structured Streaming, partitioned by date and hour, with checkpoints on MinIO.
- Silver span table in Apache Hudi (Merge on Read), keyed on `trace_id` + `span_id`, so late and duplicate spans are upserted.
- Gold tables: RED metrics per service per minute (p50, p95, p99), SLO burn, service dependency graph.
- Anomaly detection on RED metrics with Spark MLlib KMeans, alerts written back to Kafka.
- Airflow DAGs for reports, Hudi maintenance, model retraining and data quality.
- Grafana dashboards backed by Trino SQL over the Hudi tables.
- One `docker-compose.yml` with three profiles: `core`, `full`, `demo`.

## Prerequisites

- Docker Engine 24+ with Docker Compose v2.20+
- GNU Make
- RAM available to Docker: 8 GB is enough for the `full` profile (about 5 GB used once it is up, measured on a laptop with 8 GB given to Docker Desktop). With the Spark chain running beside it (Bronze stream and `pipeline_loop`, see [spark/README.md](spark/README.md#cores-and-memory)), give Docker 12 GB: about 9 GB is used.
- About 20 GB of free disk: the images take about 15 GB, plus the build cache and the volumes.
- First start: `make up-full` pulls and builds the images, which takes several minutes the first time (the Java services and the Hive Metastore image are the slowest), and the first Spark job downloads its packages into the `spark-ivy` volume (about 860 MB, about 5 minutes). Later starts take 2 to 3 minutes.

| Profile | What runs |
|---|---|
| `core` | Kafka, MinIO, Spark master and worker |
| `full` | core + collector, the 5 services, Toxiproxy, Kafka UI, Postgres, Hive Metastore, Airflow, Trino, Grafana |
| `demo` | full + k6 load generator |

## Quick start

```
cp .env.example .env
make up-full     # full profile, builds the images, waits until every service is healthy
make order       # one food order through the gateway
make demo        # k6 traffic (lunch profile, 2 minutes by default)
make bronze      # start the Bronze streaming job on the Spark cluster
```

`make up` starts only the `core` profile. Kafka topics are created at startup by `kafka-init`; `make topics` runs the same script again.

`make demo` starts only what is missing and never rebuilds or recreates running containers, so a job running on the Spark cluster (for example `make bronze`) keeps running. After a code change, run `make up-full`, which rebuilds the images.

Stop with `make down`. Remove all data with `make clean`. A step by step demo of the whole platform is in [docs/demo.md](docs/demo.md).

## Make targets

`make help` lists them all.

| Target | What it does |
|---|---|
| `make up` | Start the `core` profile (Kafka, MinIO, Spark) |
| `make up-full` | Start the `full` profile, rebuilding images, and wait until every service is healthy |
| `make demo` | Start what is missing plus the k6 load generator, without recreating running containers |
| `make down` | Stop all containers, keep volumes |
| `make clean` | Stop all containers and remove volumes |
| `make ps`, `make logs s=<service>` | Container status, follow logs |
| `make topics` | Create the Kafka topics (idempotent) |
| `make seed` | Push sample OTLP spans to `otel.traces` (useful with `core` only) |
| `make order` | Place one food order through the gateway |
| `make bronze` | Start the Bronze streaming job (log: `/tmp/bronze_ingest.log` in `spark-master`) |
| `make dlq-peek`, `make bad-message` | Read `otel.traces.dlq`, send one malformed message to `otel.traces` |
| `make chaos`, `make chaos FAULT=F2` | Inject fault F1 (2 s latency on payments) or F2 (errors on restaurants) |
| `make heal`, `make chaos-status` | Clear every fault, show active faults and the open incident |
| `make control` | Run the F5 control peak (no fault) |
| `make day` | Replay an accelerated food delivery day (24 min) |
| `make test`, `make lint` | Spark and Airflow tests, ruff |

## Service URLs

| Service | URL | Notes |
|---|---|---|
| Gateway (API entry) | http://localhost:8000 | `/api/menu/{id}`, `/api/orders`, `/api/payments` |
| Grafana | http://localhost:3000 | login from `.env` |
| Airflow | http://localhost:8081 | login from `.env` |
| Trino | http://localhost:8082 | any user name, no password |
| Spark master UI | http://localhost:8080 | |
| Spark worker UI | http://localhost:8083 | |
| MinIO console | http://localhost:9001 | login from `.env` |
| MinIO S3 API | http://localhost:9000 | |
| Kafka UI | http://localhost:8085 | cluster `tracelake`, topics and consumer lag |
| Kafka (host clients) | localhost:9094 | inside the network: `kafka:9092` |
| OTLP gRPC / HTTP | localhost:4317 / localhost:4318 | |
| Toxiproxy API | http://127.0.0.1:8474 | local only, used by `make chaos` and `make heal` |

## Versions

| Component | Version |
|---|---|
| Apache Kafka | 3.9.1 (KRaft, no ZooKeeper) |
| Apache Spark | 3.5.5 (Scala 2.12, Java 17, Python 3) |
| Apache Hudi | 1.0.2, bundle `hudi-spark3.5-bundle_2.12` |
| hadoop-aws | 3.3.4 (matches the Hadoop client in Spark 3.5) |
| MinIO | `pgsty/minio` RELEASE.2026-08-04T00-00-00Z |
| OTel Collector contrib | 0.120.0 |
| Apache Airflow | 2.10.5 (Python 3.11, LocalExecutor) |
| Trino | 470 |
| Grafana | 11.5.2 with `trino-datasource` 1.0.11 |
| k6 | 0.57.0 |
| PostgreSQL | 16.4 |

The Hudi bundle is picked to match the Spark minor version (`spark3.5`) and Scala version (`2.12`). If you bump Spark, bump the bundle in [spark/common/spark_session.py](spark/common/spark_session.py) too. The official `minio/minio` images are no longer published on Docker Hub, so we use the community build from `pgsty`.

## Repo layout

```
.
├── docker-compose.yml     one file, three profiles
├── Makefile               stack, traffic, fault and pipeline targets (make help)
├── contracts/             Avro schemas for spans and metrics
├── docs/                  architecture, ADRs, demo script
├── services/              gateway, orders, restaurants, payments, delivery
├── otel/                  collector config and image
├── loadgen/               k6 profiles, fault injection and incidents.csv
├── kafka/                 topic creation and sample data
├── lakehouse/             MinIO buckets, Trino catalog, Hudi table design
├── spark/                 streaming and batch jobs, shared session, tests
├── airflow/               DAGs and DAG import tests
├── grafana/               provisioning and dashboards
└── .github/               CI, templates, CODEOWNERS
```

## Roadmap

1. **Foundations**: repo, compose profiles, contracts, ADRs, CI.
2. **Walking skeleton**: services emit spans, collector to Kafka, Bronze ingest running.
3. **Core pipeline**: Silver Hudi spans, Gold RED metrics, Hive Metastore with Hudi hive sync, Trino and Grafana on top.
4. **Anomaly detection and SLOs**: KMeans on RED metrics, SLO burn rates, alerts topic.
5. **Hardening**: chaos tests with Toxiproxy, data quality checks, Hudi compaction and cleaning, schema evolution.
6. **v1.0**: documented install, stable dashboards, tagged release.

## License

MIT. See [LICENSE](LICENSE).
