# tracelake

A real-time observability platform for microservices, demonstrated on a food delivery platform: it collects traces and metrics with OpenTelemetry,  streams them through Kafka, stores them in a Hudi lakehouse, detects performance anomalies with Spark, and shows service health in Grafana.

[Guide en français pour lancer la simulation complète sur une VM Azure](docs/demo-azure.md)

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

## Kafka topics

| Topic | Partitions | Content | Read by |
|---|---|---|---|
| `otel.traces` | 6 | OTLP JSON spans of the five services, keyed by trace id | `bronze_ingest.py` |
| `otel.traces.dlq` | 3 | `otel.traces` messages Bronze cannot parse | `make dlq-peek` |
| `otel.metrics` | 3 | OTLP JSON metrics of the five services, every 15 s (HTTP, JVM, DB pool) | Not read by Spark yet; Kafka UI, `kafka-console-consumer` |
| `otel.logs` | 3 | OTLP JSON logs | Not read yet |
| `alerts` | 1 | Anomaly alerts and failed data quality checks | `check_stages.py` (pipeline check), Kafka UI |

Retention and producers are in [kafka/README.md](kafka/README.md), metric names per service in [docs/architecture.md](docs/architecture.md#metrics).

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
- RAM available to Docker: 8 GB is enough for the `full` profile (about 5 GB used once it is up, measured on a laptop with 8 GB given to Docker Desktop). With the Spark chain running beside it (Bronze stream and `pipeline_loop`, see [spark/README.md](spark/README.md#cores-and-memory)), give Docker 12 GB and start with `make demo-lite`: the measured peaks add up to 11.2 GiB with everything running (see [Memory on demo day](#memory-on-demo-day)).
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
make demo        # k6 traffic (lunch profile, K6_DURATION, 60 minutes by default)
make bronze      # start the Bronze streaming job, returns once it has a Spark executor
make loop        # start pipeline_loop (Silver, Gold, detection every minute)
```

For the Spark chain, keep this order and run each command after the previous one has returned: `make bronze`, then `make loop`. On a new `spark-ivy` volume, the first Spark job downloads about 860 MB of packages, and two jobs downloading at the same time corrupt the cache; `make bronze` returns only once that download is done. `make loop` refuses to start before Bronze has written its first file.

`make up` starts only the `core` profile. Kafka topics are created at startup by `kafka-init`; `make topics` runs the same script again.

`make demo` starts only what is missing and never rebuilds or recreates running containers, so a job running on the Spark cluster (for example `make bronze`) keeps running. After a code change, run `make up-full`, which rebuilds the images.

Stop with `make down`. Remove all data with `make clean`. A step by step demo of the whole platform is in [docs/demo.md](docs/demo.md).

### Demo day

```
make demo-lite   # full profile and k6, without Kafka UI and Airflow
make bronze
make loop
make airflow-on  # only for the Airflow step, then make airflow-off
```

### Demo menu

`make menu` runs [scripts/demo.sh](scripts/demo.sh), a numbered menu that wraps the make targets and prints each command before running it:

| Option | What it does |
|---|---|
| 1 | Preflight: Docker context `desktop-linux`, Docker reachable, repo root, containers of the same project from another folder, `TRACELAKE_LOOP_LOCK` in compose and in the running spark-master |
| 2 | `make demo-lite` (no Kafka UI, no Airflow), then waits until all services are healthy |
| 3 | k6 for a duration you choose (default 120m) |
| 4 | `make bronze`, `make catchup`, `make loop`, then checks 10 s later that the loop still runs; if it exited, prints the end of its log in red and names the job holding the loop lock |
| 5 | Last detection (window, root cause, candidates) and Gold rows per service |
| 6 | Prediction: checks 25 Gold rows per service, pauses the loop, runs `predict_red_metrics`, restarts the loop |
| 7, 8 | Inject F1, F2 or F5 and wait for the detection; heal and show `incidents.csv` |
| 9 | Starts Airflow (and Grafana if needed), stopping k6 first when the host has less than 1.5 GB available; runs `make demo-checks` (a refusal is shown in yellow), prints the URLs, offers to pause the loop, reminds to run 16 after |
| 10 | Empties the `silver` and `gold` buckets after a confirmation and rebuilds the last hour (tables refused for timeline layout 2) |
| 11, 12, 13 | Open the URLs; full auto (1 to 4, wait for Gold, 6); `make down` (volumes kept) |
| 14, 15 | Kafka UI on (http://localhost:8085) and off |
| 16 | Airflow off (`make airflow-off`) |

Options 9 and 14 warn when the other one (Airflow or Kafka UI) already runs: run them one at a time, see the memory section below.

### Memory on demo day

Peaks measured with `docker stats` on a fresh install, with k6, Bronze, `pipeline_loop`, Grafana and Airflow running and an F1 fault injected: spark-master 3.0 GiB, spark-worker 2.1 GiB, trino 1.3 GiB, the whole stack 11.2 GiB on 12 GB of Docker memory. The host (16 GB) had 820 MB left at the peak. So:

- Use `make demo-lite`, which leaves out Kafka UI and Airflow; start Airflow only when you show it (`make airflow-on`, `make airflow-off`).
- Close the browser except one window, and every other application.
- Never run `make catchup` or `lakehouse_verify` while `pipeline_loop` runs: they wait for a worker core the loop holds, and their driver adds to spark-master beside the loop. `make catchup` refuses to run while the loop runs.

The full table is in [docs/demo.md](docs/demo.md#memory-on-demo-day).

## Make targets

`make help` lists them all.

| Target | What it does |
|---|---|
| `make up` | Start the `core` profile (Kafka, MinIO, Spark) |
| `make up-full` | Start the `full` profile, rebuilding images, and wait until every service is healthy |
| `make demo` | Start what is missing plus k6 for `K6_DURATION` (default 60m), without recreating running containers |
| `make demo-lite` | Same as `make demo` without Kafka UI and Airflow, for 12 GB of Docker memory |
| `make airflow-on`, `make airflow-off` | Start Airflow (webserver, scheduler, Postgres) on a running stack, stop it again |
| `make down` | Stop all containers, keep volumes |
| `make clean` | Stop all containers and remove volumes |
| `make ps`, `make logs s=<service>` | Container status, follow logs |
| `make topics` | Create the Kafka topics (idempotent) |
| `make seed` | Push sample OTLP spans to `otel.traces` (useful with `core` only) |
| `make order` | Place one food order through the gateway |
| `make bronze` | Start the Bronze streaming job and wait until it has an executor (log: `/tmp/bronze_ingest.log` in `spark-master`) |
| `make loop` | Start `pipeline_loop` once Bronze has a file; refused if it already runs (log: `/tmp/pipeline_loop.log`) |
| `make catchup` | One `pipeline_loop` cycle over the last 60 minutes (`CATCHUP_MINUTES`); refused while `pipeline_loop` runs |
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
