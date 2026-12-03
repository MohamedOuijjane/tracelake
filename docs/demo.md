# Live demo

A step by step demo of the whole platform, about 10 minutes, for one person on a laptop. Each step gives the command or URL, what to show on screen, and one sentence to say.

Steps 1 to 4, 7 and 8 work on `develop` today (the detection part of step 7 with the Spark fixes merged). Steps 5, 6 and 9 depend on work still in progress: their commands are the ones that will be used, and they are listed under [To verify at integration](#to-verify-at-integration).

## Before you start

| Item | Value |
|---|---|
| Machine | Linux or macOS laptop, 4 cores or more, Docker Engine 24+ with Compose v2.20+, GNU Make, `curl`, `python3` |
| Docker memory | 12 GB given to Docker: the full profile with k6, the Bronze stream and the Spark chain (`pipeline_loop`) uses about 9 GB. 8 GB is enough for the stack alone (about 5 GB used once it is up), not with the Spark chain |
| Disk | about 20 GB free (images about 15 GB, plus volumes) |
| `.env` | `cp .env.example .env` once. Logins for Grafana, Airflow and MinIO are in it |
| First start | several minutes to pull and build the images, plus about 5 minutes for the first Spark job to download its packages (860 MB, cached afterwards in the `spark-ivy` volume) |
| Later starts | 2 to 3 minutes for `make up-full` |

Do a full dry run the day before, so images are built and the Spark packages are cached. Then, 15 minutes before the demo:

```
make up-full
K6_DURATION=60m make demo
make bronze
docker compose exec -d spark-master bash -c \
  'bash /opt/tracelake/spark/submit.sh pipeline_loop > /tmp/pipeline_loop.log 2>&1'
```

`pipeline_loop` runs Silver, Gold, anomaly detection and root cause every minute (see [spark/README.md](../spark/README.md#run-order-on-the-local-cluster)); leave it 15 minutes so the detection has a baseline.

Open these tabs in advance:

| Tab | URL | Login |
|---|---|---|
| Kafka UI | http://localhost:8085 | none |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| Trino UI | http://localhost:8082 | any user name, no password |
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Spark master UI | http://localhost:8080 | none |

Ports used on the host: 3000, 4317, 4318, 7077, 8000, 8080, 8081, 8082, 8083, 8085, 9000, 9001, 9094, and 8474 on 127.0.0.1 only.

## Steps

### 1. The stack is up (1 min)

```
make up-full
make ps
```

Show: every long-running container `healthy`; the three `*-init` jobs `Exited (0)`.

Say: "One `make up-full` starts five instrumented services, Kafka, the lakehouse, Spark, Airflow, Trino and Grafana, and waits until every one of them is healthy."

### 2. Traffic and live spans (1.5 min)

```
K6_DURATION=15m make demo
```

`K6_DURATION` overrides the 2 minute default from `.env`, so traffic lasts the whole demo. `make demo` only starts k6 and never recreates the running containers, so the Bronze job started before the demo keeps running.

If a k6 container is left from an earlier run, it keeps its old duration. Until #70 is merged (it recreates k6 on every `make demo`), remove it first: `docker compose rm -sf k6`.

Show: Kafka UI, http://localhost:8085, cluster `tracelake`, Topics, `otel.traces`, Messages. Turn on live mode: new OTLP JSON messages keep arriving. Point at `service.name` in a message and at the 6 partitions.

Say: "k6 simulates customers browsing menus and ordering lunch; every request produces spans that the OpenTelemetry Collector streams into Kafka."

### 3. One order, followed end to end (1.5 min)

`make order` places an order but does not print its trace id, so for the demo send the same order with a trace id you choose:

```
TRACE=$(python3 -c 'import secrets; print(secrets.token_hex(16))'); echo $TRACE
curl -s -X POST localhost:8000/api/orders \
  -H 'Content-Type: application/json' \
  -H "traceparent: 00-$TRACE-$(python3 -c 'import secrets; print(secrets.token_hex(8))')-01" \
  -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":2}],"address":"12 Rue de la Paix"}'
```

Show: the answer `201` with `"status":"CONFIRMED"`, a `courier_id` and an `eta_minutes`. Then in Kafka UI, topic `otel.traces`, Messages, search for the trace id: the messages of that one trace come from gateway, orders, restaurants, payments and delivery, all in one partition.

Say: "This one order crossed five services in three languages, and every span carries the same trace id, so we can rebuild the whole call path."

### 4. Bronze files in MinIO (1 min)

Show: MinIO console, http://localhost:9001, bucket `bronze`, folder `otel_traces/`, then `date=<today>/hour=<now>/`: Parquet files written every 30 seconds.

Say: "A Spark Structured Streaming job copies every Kafka message into Parquet, partitioned by date and hour, so the raw data can always be replayed."

If the folder is empty, check that the Bronze job runs: `docker compose exec spark-master tail -n 20 /tmp/bronze_ingest.log`.

### 5. Silver and Gold in Trino (1.5 min)

Build Silver and Gold for today (run before the demo if it takes too long live):

```
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh silver_spans --date $(date -u +%F)
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh gold_red_metrics --date $(date -u +%F)
```

Then in the Trino UI or the CLI:

```
docker compose exec trino trino --execute "SELECT count(*) AS spans FROM hudi.silver.spans"
docker compose exec trino trino --execute "SELECT service, minute, request_count, error_count, error_rate, p95_ms FROM hudi.gold.red_metrics ORDER BY minute DESC, service LIMIT 10"
```

Show: the span count, then one row per service per minute with request count, errors and p95.

Say: "Silver keeps exactly one row per span in Apache Hudi, and Gold turns them into rate, errors and latency per service and per minute."

### 6. Grafana (1 min)

Show: Grafana, http://localhost:3000, Dashboards, `RED overview` (uid `red-overview`), last 30 minutes. Three panels: `Requests per minute`, `Error rate`, `Latency p95 (ms)`, one line per service; the `service` variable filters them.

Say: "This is what an operator watches: who is busy, who fails, who is slow."

### 7. Inject a fault: payments slows down (2 min)

Measure an order before the fault, inject F1, measure again:

```
curl -s -o /dev/null -w 'order took %{time_total} s\n' -X POST localhost:8000/api/orders -H 'Content-Type: application/json' -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":1}]}'
make chaos
curl -s -o /dev/null -w 'order took %{time_total} s\n' -X POST localhost:8000/api/orders -H 'Content-Type: application/json' -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":1}]}'
```

Show: an order takes about 0.2 s before and a little over 2 s during F1. Measured on spans, the orders to payments call goes from about 90 ms to about 2100 ms while the payments SERVER span stays near 90 ms (the delay is in the network, see [loadgen/chaos](../loadgen/chaos/README.md)). Then, after Gold has a few minutes of F1, the `Latency p95 (ms)` panel in Grafana rises for orders and gateway.

Then the detection result, 3 to 4.5 minutes after `make chaos` (the loop runs 2 to 3 minutes behind real time):

```
docker compose exec spark-master tail -n 1 /tmp/pipeline_loop.log
```

Show: in Kafka UI, topic `alerts`, the new alerts for orders and gateway; in the last loop line, `"root_cause": "payments"`, with orders ranked after it.

Say: "We slowed payments down on purpose; the platform sees orders and gateway get slower too, but names payments as the cause."

### 8. Heal and the ground truth (1 min)

```
make chaos-status
make heal
cat loadgen/chaos/incidents.csv
```

Show: the active `f1_latency` toxic and the open incident, then after `make heal` no toxic, and the incident line with its start and end time:

```
incident_id,fault,target_service,start_ts,end_ts
F1-20261202T120000Z,F1,payments,2026-12-02T12:00:00Z,2026-12-02T12:02:00Z
```

Say: "Every fault we inject is written down with its exact start and end, which is how we measure if detection is right and how fast it is."

### 9. Airflow (1 min)

Show: Airflow, http://localhost:8081, DAGs `daily_performance_report`, `data_quality`, `hudi_maintenance`, `model_retrain`. Unpause and trigger the two that query the lakehouse:

```
docker compose exec airflow-scheduler airflow dags unpause data_quality
docker compose exec airflow-scheduler airflow dags trigger data_quality
docker compose exec airflow-scheduler airflow dags unpause daily_performance_report
docker compose exec airflow-scheduler airflow dags trigger daily_performance_report
```

Show: the runs turning green in the Grid view; the report file `reports/<date>.csv` in the MinIO `gold` bucket.

Say: "Airflow runs the checks and the daily report on a schedule, so nobody has to start them by hand."

## If something fails

| Problem | Fix |
|---|---|
| A port is taken (`bind: address already in use`) | Find the program with `ss -ltnp \| grep :<port>` (macOS: `lsof -i :<port>`) and stop it. The ports are listed in [Before you start](#before-you-start) |
| Docker Hub limit (`429 Too Many Requests` on pull) | `docker login`, then retry. Before the demo day, pull everything once with `docker compose --profile demo pull` so nothing is pulled live |
| A container is not healthy | `make ps` to find it, `make logs s=<service>` to read why, then `make up-full` again. A Java service (orders, gateway, Trino) may need up to 1 minute after start |
| Spark jars downloading (Bronze writes nothing for minutes) | Normal on the first Spark job after a new `spark-ivy` volume: about 5 minutes. Run `make bronze` once before the demo and do not run `make clean` (it removes the cache). Follow with `docker compose exec spark-master tail -f /tmp/bronze_ingest.log` |
| k6 not running (no new messages in Kafka UI) | `docker compose ps -a k6`. It stops after `K6_DURATION` (2 minutes by default): run `docker compose rm -sf k6` then `K6_DURATION=15m make demo` again. `docker compose logs k6` shows its errors |

## Backup

Record one full run the day before and keep the file with the slides.

- OBS Studio (Linux, macOS): a Display Capture source, 1920x1080, 30 fps, output MP4. On Linux with Wayland pick the PipeWire screen capture source.
- Linux GNOME without extra software: `Ctrl+Shift+Alt+R` starts and stops a screen recording (saved in `~/Videos`).
- macOS without extra software: `Cmd+Shift+5`, Record Entire Screen.

Use a terminal font of 16 pt or more, close notifications, and record the steps in the order above with the same commands, so the video can replace any live step that fails.

## To verify at integration

These parts depend on work still in progress and could not be run end to end on `develop` yet. Check each one at the integration run and update this file.

- Step 5: Trino sees no `silver` or `gold` schema today. Silver is written to MinIO, but the tables are not registered in the Hive Metastore (Hudi hive sync is off). The Bronze stream also holds both Spark worker cores, so the batch jobs wait until it is stopped.
- Step 6: the three panels read `hudi.gold.red_metrics`, so they stay empty until step 5 works.
- Step 7, detection: works with `pipeline_loop` once the Spark fixes are merged (measured: F1 reported with root cause `payments` 3 to 4.5 minutes after it starts). Needs 12 GB of Docker memory with the full profile.
- Step 9: all DAGs are paused by default, `data_quality` and `daily_performance_report` query the Silver and Gold tables of step 5, and the Gold refresh task in `daily_performance_report` is still a TODO.
