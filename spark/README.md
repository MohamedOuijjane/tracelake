# spark

PySpark jobs for the lakehouse. Spark 3.5.5, Scala 2.12, Hudi 1.0.2, Python 3.10 (the version of the Spark image; CI tests with the same one).

| Job | Mode | Input | Output |
|---|---|---|---|
| [bronze_ingest.py](jobs/bronze_ingest.py) | Structured Streaming | Kafka `otel.traces` | `s3a://bronze/otel_traces`, Kafka `otel.traces.dlq` |
| [silver_spans.py](jobs/silver_spans.py) | batch | Bronze | `s3a://silver/spans` (Hudi MoR), `s3a://silver/quarantine/spans` |
| [silver_service_calls.py](jobs/silver_service_calls.py) | batch | Silver spans | `s3a://silver/service_calls` (Hudi MoR) |
| [gold_red_metrics.py](jobs/gold_red_metrics.py) | batch | Silver spans | `s3a://gold/red_metrics` (Hudi CoW) |
| [gold_dependency_graph.py](jobs/gold_dependency_graph.py) | batch | Silver service calls | `s3a://gold/dependency_graph` (Hudi CoW) |
| [anomaly_detection.py](jobs/anomaly_detection.py) | batch, MLlib | Gold RED | `s3a://gold/anomalies` (Hudi CoW), Kafka `alerts` |
| [predict_red_metrics.py](jobs/predict_red_metrics.py) | batch, MLlib | Gold RED | `s3a://gold/red_predictions` (Hudi CoW) |
| [root_cause.py](jobs/root_cause.py) | batch | Silver service calls | Ranked candidates as JSON on stdout |
| [pipeline_loop.py](jobs/pipeline_loop.py) | loop | Bronze | the six batch jobs above, every minute, in one session |
| [check_stages.py](jobs/check_stages.py) | batch, read only | every layer, `alerts` | One JSON report of checks per stage |
| [evaluate_incidents.py](jobs/evaluate_incidents.py) | plain Python | `incidents.csv`, `detections.jsonl` | Precision, recall, detection delay |
| [hudi_maintenance.py](jobs/hudi_maintenance.py) | batch from Airflow | Silver spans | Hudi compaction and cleaning actions for Silver spans |
| [train_anomaly_model.py](jobs/train_anomaly_model.py) | batch from Airflow | Gold RED | Dated KMeans versions in `s3a://gold/models/red_kmeans_versions` |

Bronze keeps each `otel.traces` message as is. Messages that are empty, not JSON, or have no `resourceSpans` array go to `otel.traces.dlq` instead (format in [kafka/README.md](../kafka/README.md#dead-letter-topic)).

Silver, service calls and Gold take `--date yyyy-MM-dd` to rebuild one day, or `--since-minutes N` to reprocess only the last N minutes. The Hudi upserts keep one row per key, so runs can overlap.

The pipeline loop writes one Gold anomaly per service, minute, and detector.
It recomputes full-day dependency aggregates for the UTC dates covered by the
catch-up window. For a standalone graph backfill, submit
`gold_dependency_graph --date YYYY-MM-DD`. Both jobs use the pipeline's Hive
Metastore URI for Trino registration.

The anomaly job trains on the Gold minutes before its scoring window and scores the 15 minutes before the latest Gold minute (that minute may still be filling). An alert needs worse health: p95 latency or error rate above the service median by `--z-threshold` robust deviations (median absolute deviation) and by at least 100 ms or 5 points. Traffic volume alone raises no alert. It also fits one KMeans model per service (saved under `--model-path/<service>`), whose alerts are kept only for minutes that pass the same health check. Alerts carry `detector` (`zscore` or `kmeans`) and `detected_at`.

The prediction job trains one regularized linear-regression model per service and RED metric
using the previous five Gold minutes as lag features. It writes a one-minute-ahead forecast and
the models to Gold. Use `--targets request_rate,error_rate,p95_ms` to forecast selected metrics,
or run the default to forecast all RED metrics.

Each run also performs a chronological backtest on the latest five available training rows per
service and metric. It prints MAE, RMSE, R2 and MAPE. MAE and RMSE use the metric's units, while
MAPE is a relative error. A random split is avoided because it would leak future observations
into the training set.

The root-cause job compares the latest complete minute of call data with the 15 minutes before it. It looks for increases in caller p95 latency, caller-to-server latency overhead, or callee error rate. Candidates farther downstream take priority over affected callers. Pass `--end` with a timezone-aware timestamp to replay a window.

[common/spark_session.py](common/spark_session.py) builds every session with the Hudi, Kafka and S3A settings. Change versions there and in [submit.sh](submit.sh) together.

## Cores and memory

The worker has 2 cores and 2 GB. [submit.sh](submit.sh) caps every application at one core (`SPARK_CORES_MAX`, default 1), so the Bronze stream and one batch application run side by side. A second batch application waits for a free core.

Executors get 768m by default (`SPARK_EXECUTOR_MEMORY`), drivers 768m (`SPARK_DRIVER_MEMORY`), and `make bronze` gives the stream 512m for both. The worker container (2560m) holds the worker daemon, the Bronze executor and one batch executor, each executor with 250 to 350 MB of JVM memory outside the heap; with a 1g batch executor it was killed for lack of memory. For a full day rebuild while Bronze is stopped, use `SPARK_EXECUTOR_MEMORY=1g`.

Drivers started by Make run inside the `spark-master` container (client mode), limited to 3584m. Measured: the `pipeline_loop` driver holds about 1.4 GB (768m heap, 220 MB metaspace, up to 500 thread stacks during Hudi writes), the Bronze driver 0.55 GB, the master 0.1 GB. `submit.sh` sets `MALLOC_ARENA_MAX=2`; without it a driver held 700 MB more than its heap. Airflow starts its own drivers inside the scheduler and submits to the same worker.

`submit.sh` also puts the Hudi bundle on the driver and executor class path. Without it, reading Hudi log files fails with `GenericData$Record cannot be cast to HoodieDeleteRecordList`.

The full profile with the Spark chain (Bronze and `pipeline_loop`) and k6 runs on 12 GB of Docker memory: measured 9.2 GB used in the Docker VM after an hour, every container healthy, including during the F5 traffic peak. On 8 GB it does not fit: the Docker VM swaps, every job slows down by minutes, and services slow down too (orders p95 above 12 seconds during F5). With 8 GB, stop what the chain does not use while it runs:

```
docker compose stop trino airflow-webserver airflow-scheduler hive-metastore hive-metastore-db kafka-ui grafana
```

### Known issues

- The `pipeline_loop` memory keeps growing, by 12 to 20 MB a minute with `MALLOC_ARENA_MAX=2` (the `spark-master` container went from 1.6 to 2.2 GB in 45 minutes). At a given time the loop driver's heap (up to 768m), metaspace (about 220 MB) and thread stacks account for most of it; what keeps growing has not been found. The 3584m limit of `spark-master` was enough for an hour of loop beside Bronze (no OOM kill); for longer runs, restart the loop.
- Silver upserts add log files between compactions. The Silver step of a cycle went from 22 to 35 seconds in 40 minutes, and after a day of runs `silver/spans` held 102 log files for 14 base files. Run the [`hudi_maintenance` DAG](../airflow/README.md) while the Silver writer and live loop are idle.

## Run order on the local cluster

```
make demo-lite                 # full profile without Kafka UI and Airflow, k6 for 60 minutes
make bronze                    # 1. Bronze stream, one core; returns once it has an executor
make loop                      # 2. to 5. Silver, service calls, Gold, anomaly detection,
                               #    root cause, every minute on the last 5 minutes
```

Run each command after the previous one has returned. On a new `spark-ivy` volume the first `spark-submit` downloads the packages (about 860 MB), and two `spark-submit` runs downloading at the same time corrupt the cache (`unresolved dependency`): `make bronze` returns only once Bronze has an executor, which means the download is done ([guard.sh](guard.sh) checks the driver process and the master's application list). `make loop` refuses to start before Bronze has written a Parquet file to `s3a://bronze/otel_traces` (the Silver step fails on an empty folder) and while a `pipeline_loop` already runs.

The first cycle after a pause should catch up: run `make catchup` before `make loop`. It runs `pipeline_loop --cycles 1 --since-minutes 60`, with the same Bronze check, and refuses to run while `pipeline_loop` runs: both need the second worker core and write the same tables. A cycle takes 75 to 150 seconds on a laptop (for example Silver 23 s, service calls 9 s, Gold 7 s, anomaly detection with training 33 s, root cause 3 s; Silver grows with the uncompacted log files, see Known issues), and the analysed window ends 2 to 3 minutes behind the wall clock. A fault is reported 3 to 4.5 minutes after it starts. Each cycle appends its root cause result to `detections.jsonl` in its data directory, `/var/lib/tracelake/pipeline_loop` in `spark-master`. The job only writes under its data root, `/var/lib/tracelake` (created by the Spark image, owned by `spark`, mode 0700; `TRACELAKE_DATA_ROOT` to change it). The job creates its data directory, `pipeline_loop` under that root, readable by its owner only. `--detections` names a file inside it; a path that leads outside, also through a link, is refused.

With `--hive-metastore-uri thrift://lakehouse-metastore:9083`, `pipeline_loop` passes the URI to Silver, service calls and Gold, which write Hudi table version 6 and register the tables in the Hive 3 metastore of [lakehouse/compose.hive3.yml](../lakehouse/compose.hive3.yml) (see [docs/lakehouse.md](../docs/lakehouse.md)). Tables already written without it use a newer timeline layout and are refused: register into new output paths.

To run one job at a time instead:

```
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh silver_spans --since-minutes 10
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh silver_service_calls --since-minutes 10
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh gold_red_metrics --since-minutes 10
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh anomaly_detection
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh predict_red_metrics
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh root_cause
```

Each `spark-submit` starts a new application, about 40 seconds before any work.

`submit.sh` resolves the Kafka, Hudi and S3A packages into `/tmp/.ivy2`, which is the `spark-ivy` docker volume shared by `spark-master` and `spark-worker`. The first job after a new volume downloads them (about 860 MB, around 5 minutes); later starts read them from the volume, even after `make down` or a rebuild. `make clean` removes the volume.

## Check each stage without Trino

`check_stages` reads the tables straight from MinIO and the `alerts` topic from Kafka, and prints a JSON report:

```
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh check_stages --date $(date -u +%F)
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh check_stages --stage gold --stage alerts
```

| Stage | What to look at |
|---|---|
| Bronze | `rows` and `rows_per_hour` rise; `latest_kafka_ts` is a few seconds old. Files: MinIO console, bucket `bronze`, `otel_traces/date=<today>/hour=<now>/` |
| DLQ | `make bad-message`, then `make dlq-peek` within 30 seconds shows the message with `"error":"not valid JSON"` |
| Silver | `duplicate_keys` is 0, `null_kind` is 0, `kinds` has SERVER, CLIENT and INTERNAL, `services` has the five services |
| Service calls | `edges` lists caller to callee pairs such as `orders->payments` |
| Gold | `duplicate_service_minute` is 0, `minutes_not_matching_server_spans` is 0 (request counts are SERVER spans only), `latest` shows the last minutes per service |
| Alerts | `messages` and the `latest` alerts with `detected_at` |

## Evaluate detection

Run faults with `make chaos` (F1), `make chaos FAULT=F2` and `make control` (F5), each followed by `make heal`, about 20 minutes apart so the 15 minute windows do not overlap. Then copy the detections next to the incident log and run the evaluator:

```bash
docker compose cp spark-master:/var/lib/tracelake/pipeline_loop/detections.jsonl loadgen/chaos/detections.jsonl
cd loadgen/chaos
python3 ../../spark/jobs/evaluate_incidents.py --grace-seconds 180
```

The evaluator counts correct service alerts for precision and detected fault incidents for recall. Delay uses the first matching detection's `detected_at`. F5 detections count as false positives. `--grace-seconds` accepts a detection after the heal when its window overlaps the fault; the chain runs 2 to 3 minutes behind, so use at least 180.

## Tests

Tests run Spark in local mode without Hudi or S3 jars. Java 17 and Python 3.10 are required, like the Spark image.

```
pip install -r requirements.txt
pytest -q
```

[test_silver_sample.py](tests/test_silver_sample.py) and [test_bronze.py](tests/test_bronze.py) read the real collector output in [kafka/samples/otel-traces-sample.jsonl](../kafka/samples/otel-traces-sample.jsonl).
