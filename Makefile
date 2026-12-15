SHELL := /bin/bash
COMPOSE := docker compose
PYTHON ?= python
CORE := $(COMPOSE) --profile core
FULL := $(COMPOSE) --profile full
DEMO := $(COMPOSE) --profile demo
ALL  := $(COMPOSE) --profile core --profile full --profile demo

.DEFAULT_GOAL := help
.PHONY: help env vm-env menu up up-full demo demo-lite demo-checks airflow-on airflow-off down clean topics logs ps test test-spark test-dags lint seed bronze loop catchup order dlq-peek bad-message chaos heal chaos-status control day

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "} {printf "  %-12s %s\n", $$1, $$2}'

env:
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example")

vm-env: ## Generate private credentials on a fresh Linux VM, preserving any existing .env
	@python3 scripts/vm_env.py

menu: ## Interactive demo menu: start, traffic, Spark, faults, prediction by number (scripts/demo.sh)
	@bash scripts/demo.sh

# Start in two steps. The first "up" starts everything, including the one-shot init jobs
# (kafka-init, minio-init, airflow-init), which exit when done. The second waits until every
# long-running service is healthy. It uses --no-deps so it does not start the init jobs a
# second time: without it, compose re-ran them during the wait (db migrate, topic and bucket
# creation against the live stack), which made the wait timing dependent.
# The service lists are read from compose, so a new service is waited on automatically.
LONG_RUNNING = $(shell $(1) config --services 2>/dev/null | grep -v -- '-init$$')

up: env ## Start the core profile (Kafka, MinIO, Spark)
	$(CORE) up -d
	$(CORE) up -d --wait --no-deps --no-recreate $(call LONG_RUNNING,$(CORE))

up-full: env ## Start the full profile (core + services, Airflow, Trino, Grafana), rebuilding images
	$(FULL) up -d --build
	$(FULL) up -d --wait --no-deps --no-recreate $(call LONG_RUNNING,$(FULL))

# Starts only what is missing. It never rebuilds or recreates running containers, so a Bronze
# job running on the Spark cluster survives. Run make up-full first to rebuild after a change.
#   1. stack down only: start the long-running services with their dependencies, so the
#      one-shot init jobs (airflow-init, kafka-init, minio-init) run once, like a first start
#   2. start the long-running services that are not running and wait until all are healthy,
#      with --no-deps so the init jobs do not run again against a live stack
#   3. recreate k6, a batch job, so K6_VUS and K6_DURATION from the command line apply
#      (K6_DURATION=15m make demo); an existing k6 container would keep its old settings
# K6_DURATION is passed to compose explicitly: without it, compose reads the 2 minute default
# from .env and traffic stopped in the middle of the demo.
K6_DURATION ?= 60m
DEMO_SERVICES = $(filter-out k6,$(call LONG_RUNNING,$(DEMO)))
demo: env ## Start the full profile plus k6 (K6_DURATION, default 60m), without recreating running containers
	@services="$(DEMO_SERVICES)"; \
	if [ -z "$$($(DEMO) ps --status running --services 2>/dev/null)" ]; then \
	  echo "demo: stack is down, starting it with its init jobs"; \
	  (set -x; $(DEMO) up -d --no-recreate $$services); \
	fi; \
	set -x; \
	$(DEMO) up -d --wait --no-deps --no-recreate $$services; \
	K6_DURATION=$(K6_DURATION) $(DEMO) up -d --no-deps --force-recreate k6

# Same as demo without Kafka UI and Airflow (webserver, scheduler and their Postgres). The
# measured peaks with the Spark chain running add up to 11.2 GiB, so on 12 GB of Docker memory
# the demo runs without them; make airflow-on starts Airflow for the Airflow step only.
LITE_EXCLUDED = k6 kafka-ui airflow-webserver airflow-scheduler airflow-postgres
LITE_SERVICES = $(filter-out $(LITE_EXCLUDED),$(call LONG_RUNNING,$(DEMO)))
demo-lite: env ## Start the full profile plus k6, without Kafka UI and Airflow (12 GB Docker memory)
	@services="$(LITE_SERVICES)"; \
	if [ -z "$$($(DEMO) ps --status running --services 2>/dev/null)" ]; then \
	  echo "demo-lite: stack is down, starting it with its init jobs"; \
	  (set -x; $(DEMO) up -d --no-recreate $$services); \
	fi; \
	set -x; \
	$(DEMO) up -d --wait --no-deps --no-recreate $$services; \
	K6_DURATION=$(K6_DURATION) $(DEMO) up -d --no-deps --force-recreate k6

AIRFLOW_SERVICES = airflow-postgres airflow-webserver airflow-scheduler
airflow-on: env ## Start Airflow (webserver, scheduler, Postgres) on a running stack and wait until healthy
	$(FULL) up -d --no-recreate airflow-webserver airflow-scheduler
	$(FULL) up -d --wait --no-deps --no-recreate $(AIRFLOW_SERVICES)

airflow-off: ## Stop Airflow again to free its memory
	$(FULL) stop $(AIRFLOW_SERVICES)

demo-checks: ## Enable and trigger Airflow quality and daily reports after live Gold data arrives
	@set -e; \
	if ! $(GUARD) running pipeline_loop; then echo "Start make loop first."; exit 1; fi; \
	ready=$$($(FULL) exec -T trino trino --output-format TSV --execute \
	  "SELECT IF(MAX(minute) >= localtimestamp - INTERVAL '5' MINUTE \
	     AND MIN(minute) < localtimestamp - INTERVAL '6' MINUTE, 1, 0) \
	   FROM hudi.gold.red_metrics WHERE minute >= localtimestamp - INTERVAL '1' HOUR"); \
	if [ "$$ready" != 1 ]; then echo "Wait for six minutes of traffic and a fresh Gold update."; exit 1; fi; \
	for dag in data_quality daily_performance_report; do \
	  $(FULL) exec -T airflow-scheduler airflow dags unpause "$$dag"; \
	  $(FULL) exec -T airflow-scheduler airflow dags trigger "$$dag"; \
	done

down: ## Stop all containers, keep volumes
	$(ALL) down

clean: ## Stop all containers and remove volumes
	$(ALL) down -v --remove-orphans

topics: ## Create Kafka topics (idempotent)
	$(CORE) exec -T kafka bash /opt/tracelake/kafka/create-topics.sh

logs: ## Follow logs (make logs s=kafka for one service)
	$(ALL) logs -f --tail=100 $(s)

ps: ## Show container status
	$(ALL) ps

test: test-spark test-dags ## Run Spark unit tests and Airflow DAG import tests

test-spark:
	cd spark && $(PYTHON) -m pytest -q

test-dags:
	$(PYTHON) -m pytest -q airflow/tests

lint: ## Run ruff on all Python code
	ruff check .
	ruff format --check .

seed: ## Push sample OTLP spans to otel.traces
	$(CORE) exec -T kafka bash /opt/tracelake/kafka/seed-sample-spans.sh

dlq-peek: ## Print the last 10 messages of otel.traces.dlq
	$(CORE) exec -T kafka bash /opt/tracelake/kafka/dlq-peek.sh

bad-message: ## Send one malformed (non JSON) message to otel.traces to test the DLQ path
	echo 'not json: {"resourceSpans": [' | $(CORE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka \
	  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic otel.traces
	@echo "sent one malformed message to otel.traces"

FAULT ?= F1
chaos: ## Inject a fault and record it in incidents.csv: F1 latency on payments (default), FAULT=F2 errors on restaurants
	bash loadgen/chaos/chaos.sh start $(FAULT)

heal: ## Clear every fault (toxics and restaurants errors) and close the open incident
	bash loadgen/chaos/chaos.sh heal

chaos-status: ## Show active toxics, the restaurants fault and the open incident
	bash loadgen/chaos/chaos.sh status

control: ## Run the F5 control peak (no fault) and record it in incidents.csv
	bash loadgen/chaos/chaos.sh start F5

# Accelerated day: 24 simulated hours in DAY_DURATION (1 min = 1 h by default). DAY_PEAK_VUS is
# the dinner peak; lunch is 70% of it. Needs the full profile up (make up-full).
DAY_PEAK_VUS ?= 20
DAY_DURATION ?= 24m
day: ## Replay an accelerated food delivery day with k6
	K6_DURATION=$(DAY_DURATION) $(DEMO) run --rm --no-deps -e LOAD_PROFILE=day \
	  -e PEAK_VUS=$(DAY_PEAK_VUS) -e LOAD_DURATION=$(DAY_DURATION) k6

order: ## Place one food order through the gateway (needs the full profile)
	curl -fsS -X POST localhost:8000/api/orders -H 'Content-Type: application/json' \
	  -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":2}],"address":"12 Rue de la Paix"}'
	@echo

# Spark jobs. The first spark-submit on a new spark-ivy volume downloads about 860 MB of packages,
# and two spark-submit runs downloading at the same time corrupt the cache (unresolved
# dependency). So make bronze returns only once Bronze has an executor, which means the cache is
# complete, and make loop and make catchup refuse to start before Bronze has written a file (the
# Silver step fails on an empty Bronze folder). Only one pipeline_loop runs at a time: the
# catch-up and the loop both need the second worker core and write the same tables.
GUARD = $(CORE) exec -T spark-master bash /opt/tracelake/spark/guard.sh
BRONZE_TIMEOUT ?= 900
CATCHUP_MINUTES ?= 60
# Looks for one committed Parquet file in Bronze through the S3 API, with the mc image of
# minio-init but not its init script (the image has no grep). Files under _temporary are
# batches Spark has not committed yet.
BRONZE_HAS_FILES = $(CORE) run --rm --no-deps -T --entrypoint sh minio-init -c \
	'mc alias set local "$$MINIO_ENDPOINT" "$$MINIO_ROOT_USER" "$$MINIO_ROOT_PASSWORD" >/dev/null \
	&& first=$$(mc find local/bronze/otel_traces --name "*.parquet" 2>/dev/null \
	  | while read -r f; do case "$$f" in *_temporary*) ;; *) echo "$$f"; break ;; esac; done) \
	&& test -n "$$first"'
NO_BRONZE_FILE = Bronze has no file yet in s3a://bronze/otel_traces: run make bronze, send traffic, wait 30 s

bronze: ## Start the Bronze stream and wait until it has an executor (log: /tmp/bronze_ingest.log)
	@if $(GUARD) running bronze_ingest; then \
	  echo "bronze: already running"; \
	else \
	  $(CORE) exec -d -e SPARK_EXECUTOR_MEMORY=512m -e SPARK_DRIVER_MEMORY=512m spark-master \
	    bash -c "bash /opt/tracelake/spark/submit.sh bronze_ingest > /tmp/bronze_ingest.log 2>&1"; \
	  sleep 2; \
	fi; \
	if ! $(GUARD) wait-executor bronze_ingest $(BRONZE_TIMEOUT); then \
	  $(CORE) exec -T spark-master tail -n 20 /tmp/bronze_ingest.log; exit 1; \
	fi
	@echo "follow with: docker compose exec spark-master tail -f /tmp/bronze_ingest.log"

loop: ## Start pipeline_loop in the background once Bronze has a file (log: /tmp/pipeline_loop.log)
	@if ! $(BRONZE_HAS_FILES); then echo "loop: $(NO_BRONZE_FILE)"; exit 1; fi; \
	if $(GUARD) running pipeline_loop; then echo "loop: pipeline_loop already runs (make loop or make catchup)"; exit 1; fi; \
	$(CORE) exec -d spark-master \
	  bash -c "bash /opt/tracelake/spark/submit.sh pipeline_loop > /tmp/pipeline_loop.log 2>&1"
	@echo "follow with: docker compose exec spark-master tail -f /tmp/pipeline_loop.log"

catchup: ## Run one pipeline_loop cycle over the last CATCHUP_MINUTES (60), refused while pipeline_loop runs
	@if ! $(BRONZE_HAS_FILES); then echo "catchup: $(NO_BRONZE_FILE)"; exit 1; fi; \
	if $(GUARD) running pipeline_loop; then echo "catchup: pipeline_loop already runs, stop it first"; exit 1; fi
	$(CORE) exec -T spark-master bash /opt/tracelake/spark/submit.sh pipeline_loop \
	  --cycles 1 --since-minutes $(CATCHUP_MINUTES)
