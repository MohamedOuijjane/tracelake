# Live demo

A step by step demo of the whole platform, about 10 minutes, for one person on a laptop. Each step gives the command or URL, what to show on screen, and one sentence to say.

For the full stack on an Ubuntu VM, follow [Démonstration sur une VM Azure](demo-azure.md). The laptop sequence below starts Airflow only for step 9.

## Before you start

| Item | Value |
|---|---|
| Machine | Linux or macOS laptop, 4 cores or more, Docker Engine 24+ with Compose v2.20+, GNU Make, `curl`, `python3` |
| Docker memory | 12 GB given to Docker, with `make demo-lite` (no Kafka UI, no Airflow). See [Memory on demo day](#memory-on-demo-day) |
| Disk | about 20 GB free (images about 15 GB, plus volumes) |
| `.env` | `cp .env.example .env` once. Logins for Grafana, Airflow and MinIO are in it |
| First start | several minutes to pull and build the images, plus about 5 minutes for the first Spark job to download its packages (860 MB, cached afterwards in the `spark-ivy` volume) |
| Later starts | 2 to 3 minutes for `make up-full` |

Do a full dry run the day before with `make up-full`, so images are built and the Spark packages are cached. Then, 15 minutes before the demo, run these three commands in this order, each one after the previous one has returned:

```
make demo-lite
make bronze
make loop
```

- `make demo-lite` starts the full profile without Kafka UI and Airflow, waits until every service is healthy, then starts k6 for `K6_DURATION` (60 minutes by default, `K6_DURATION=90m make demo-lite` to change it).
- `make bronze` starts the Bronze stream and returns only once it has a Spark executor. On a new `spark-ivy` volume this includes the package download (about 5 minutes). Do not start another Spark job before it returns: two jobs downloading at the same time corrupt the cache.
- `make loop` starts `pipeline_loop`, which runs Silver, Gold, anomaly detection and root cause every minute (see [spark/README.md](../spark/README.md#run-order-on-the-local-cluster)). It refuses to start until Bronze has written its first file (about 30 seconds after `make bronze` with traffic), and refuses if a `pipeline_loop` already runs. Leave it 15 minutes so the detection has a baseline.

To fill Silver and Gold with the last hour at once (after a restart, for example), run `make catchup` instead of waiting, before `make loop`: it runs one cycle over the last 60 minutes and refuses to run while `pipeline_loop` runs.

Open these tabs in advance:

| Tab | URL | Login |
|---|---|---|
| Kafka UI (not started by `make demo-lite`, see step 2) | http://localhost:8085 | none |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| Trino UI | http://localhost:8082 | any user name, no password |
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Spark master UI | http://localhost:8080 | none |

Ports used on the host: 3000, 4317, 4318, 7077, 8000, 8080, 8081, 8082, 8083, 8085, 9000, 9001, 9094, and 8474 on 127.0.0.1 only.

## Steps

### 1. The stack is up (1 min)

```
make ps
```

Show: every long-running container `healthy`; the `*-init` jobs `Exited (0)`.

Say: "One command starts five instrumented services, Kafka, the lakehouse, Spark, Trino and Grafana, and waits until every one of them is healthy."

### 2. Traffic and live spans (1.5 min)

k6 already runs, started by `make demo-lite`. Kafka UI is not part of `make demo-lite`; start it for steps 2 and 3 only, and stop it after step 3:

```
docker compose --profile full up -d --no-deps kafka-ui
docker compose stop kafka-ui
```

If k6 has stopped, `make demo-lite` again recreates it with `K6_DURATION` (60 minutes by default) and leaves the other containers and the Spark jobs running.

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

`pipeline_loop` (`make loop`) builds Silver and Gold every minute. Do not run `silver_spans` or `gold_red_metrics` by hand during the demo: with Bronze and the loop running, both worker cores are taken and the job waits for a core. In the Trino UI or the CLI:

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

Watch **Grafana → Alerting → Alert rules → TraceLake service anomaly**. Keep F1 active until Spark publishes at least two complete abnormal minutes for the same service and Grafana evaluates them. Check the detection result in the loop log. Delays vary with the machine.

```
docker compose exec spark-master tail -n 1 /tmp/pipeline_loop.log
```

Show: in the last loop line, `"root_cause": "payments"`, with orders ranked after it, and the alerts for orders and gateway (also in Kafka UI, topic `alerts`, if it runs).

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

On `make demo-lite`, start Airflow about two minutes before this step with `make airflow-on`. The full profile already includes it. Wait for at least six minutes of processed traffic before triggering the checks.

```
make demo-checks
```

In Airflow at http://localhost:8081, open the Grid for `data_quality` and `daily_performance_report`. The command enables both schedules and triggers the runs. Check for green tasks and inspect `quality/<run_id>.json` and `reports/<date>.csv` in the MinIO `gold` bucket.

Leave `hudi_maintenance` and `model_retrain` paused during the live loop. On a laptop you can stop Airflow with `make airflow-off` after both runs finish.

Say: "Airflow runs the checks and the daily report on a schedule, so nobody has to start them by hand."

## If something fails

| Problem | Fix |
|---|---|
| A port is taken (`bind: address already in use`) | Find the program with `ss -ltnp \| grep :<port>` (macOS: `lsof -i :<port>`) and stop it. The ports are listed in [Before you start](#before-you-start) |
| Docker Hub limit (`429 Too Many Requests` on pull) | `docker login`, then retry. Before the demo day, pull everything once with `docker compose --profile demo pull` so nothing is pulled live |
| A container is not healthy | `make ps` to find it, `make logs s=<service>` to read why, then `make up-full` again. A Java service (orders, gateway, Trino) may need up to 1 minute after start |
| `make bronze` waits for minutes | Normal on the first Spark job after a new `spark-ivy` volume: the packages download takes about 5 minutes, and `make bronze` returns when it is done. Run it once before the demo and do not run `make clean` (it removes the cache). Follow with `docker compose exec spark-master tail -f /tmp/bronze_ingest.log` |
| `unresolved dependency` in a Spark log | Two Spark jobs downloaded into an empty `spark-ivy` volume at the same time. Stop the jobs, `docker compose down`, `docker volume rm <project>_spark-ivy`, then `make demo-lite`, `make bronze`, `make loop` again, in that order |
| `make loop` says Bronze has no file yet | Bronze writes every 30 seconds once there is traffic. Check that k6 runs (next line) and retry |
| k6 not running (no new messages in Bronze) | `docker compose ps -a k6`. It stops after `K6_DURATION` (60 minutes by default with `make demo-lite` and `make demo`): run `make demo-lite` again. `docker compose logs k6` shows its errors |
| Docker Desktop stops or a container is killed for lack of memory | See [Memory on demo day](#memory-on-demo-day): close the other applications, stop Kafka UI and Airflow |

## Memory on demo day

Peaks measured with `docker stats` on a fresh install, with k6, the Bronze stream, `pipeline_loop`, Grafana and Airflow running and an F1 fault injected:

| Container | Peak | Limit |
|---|---|---|
| spark-master (Bronze and `pipeline_loop` drivers) | 3.0 GiB | 3.5 GiB |
| spark-worker | 2.1 GiB | 2.5 GiB |
| trino | 1.3 GiB | 2 GiB |
| airflow-webserver | 785 MiB | 1.5 GiB |
| kafka | 588 MiB | 1.5 GiB |
| airflow-scheduler | 565 MiB | 2 GiB |
| hive-metastore | 538 MiB | 1.25 GiB |
| minio | 423 MiB | 1 GiB |
| orders, gateway | about 400 MiB each | 768 MiB |
| otel-collector | 394 MiB | 512 MiB |
| all the others | 20 to 220 MiB each | |
| **Total** | **about 11.4 GiB** | on 12 GB of Docker memory |

The otel-collector row comes from a later run, after the services started to export metrics every 15 s: `make demo-lite`, 2 minutes of k6, then the F5 control peak (`make control`, 108 virtual users for 3 minutes), with `docker stats` every 15 s. The collector stayed between 366 and 394 MiB during the peak, which is 77 % of its 512 MiB limit. Of that, the process itself used at most 220 MiB (RSS) and its Go heap at most 66 MiB; the rest is page cache counted by `docker stats`. `memory_limiter` starts to refuse data when the heap goes above 307 MiB (its 409 MiB limit, 80 % of 512, minus the 102 MiB spike margin), far above the 66 MiB seen, and its logs and the collector counters showed no refused and no failed span, metric point or log record. At the previous 384 MiB limit the collector already reached 367 MiB (96 %) at normal traffic, so the limit was raised to 512 MiB. The total adds this increase to the earlier measurement.

On a laptop with 16 GB, the host had only 820 MB left at the peak, and Docker Desktop was killed twice for lack of memory during earlier runs. So, on demo day:

- Start with `make demo-lite`: no Kafka UI (about 250 MB) and no Airflow (webserver, scheduler and their Postgres, about 1.4 GB). Start Kafka UI only for steps 2 and 3, and Airflow only for step 9 (`make airflow-on`, then `make airflow-off`).
- Close the browser except one window with the demo tabs, and every other application.
- Never run `make catchup` or `lakehouse_verify` while `pipeline_loop` runs. Both need the worker core the loop holds, so they wait (`lakehouse_verify` waited 17 minutes in a test), and their driver runs in spark-master beside the loop, which reached 3.0 of its 3.5 GiB. `make catchup` refuses to start while the loop runs; for `lakehouse_verify`, stop the loop first.

## Backup

Record one full run the day before and keep the file with the slides.

- OBS Studio (Linux, macOS): a Display Capture source, 1920x1080, 30 fps, output MP4. On Linux with Wayland pick the PipeWire screen capture source.
- Linux GNOME without extra software: `Ctrl+Shift+Alt+R` starts and stops a screen recording (saved in `~/Videos`).
- macOS without extra software: `Cmd+Shift+5`, Record Entire Screen.

Use a terminal font of 16 pt or more, close notifications, and record the steps in the order above with the same commands, so the video can replace any live step that fails.

## Final checks

- Confirm that all seven quality checks ran and the CSV includes the simulation date and active services.
- After `make heal`, wait for fresh normal RED minutes and verify the alert returns to Normal. Error or No Data needs investigation.
