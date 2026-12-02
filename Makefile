SHELL := /bin/bash
COMPOSE := docker compose
PYTHON ?= python
CORE := $(COMPOSE) --profile core
FULL := $(COMPOSE) --profile full
DEMO := $(COMPOSE) --profile demo
ALL  := $(COMPOSE) --profile core --profile full --profile demo

.DEFAULT_GOAL := help
.PHONY: help env up up-full demo down clean topics logs ps test test-spark test-dags lint seed bronze order dlq-peek bad-message chaos heal chaos-status control day

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "} {printf "  %-12s %s\n", $$1, $$2}'

env:
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example")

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
DEMO_SERVICES = $(filter-out k6,$(call LONG_RUNNING,$(DEMO)))
demo: env ## Start the full profile plus the k6 load generator, without recreating running containers
	@services="$(DEMO_SERVICES)"; \
	if [ -z "$$($(DEMO) ps --status running --services 2>/dev/null)" ]; then \
	  echo "demo: stack is down, starting it with its init jobs"; \
	  (set -x; $(DEMO) up -d --no-recreate $$services); \
	fi; \
	set -x; \
	$(DEMO) up -d --wait --no-deps --no-recreate $$services; \
	$(DEMO) up -d --no-deps --force-recreate k6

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
	$(DEMO) run --rm --no-deps -e LOAD_PROFILE=day -e PEAK_VUS=$(DAY_PEAK_VUS) \
	  -e LOAD_DURATION=$(DAY_DURATION) k6

order: ## Place one food order through the gateway (needs the full profile)
	curl -fsS -X POST localhost:8000/api/orders -H 'Content-Type: application/json' \
	  -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":2}],"address":"12 Rue de la Paix"}'
	@echo

bronze: ## Start the Bronze streaming job on the Spark cluster (log: /tmp/bronze_ingest.log)
	$(CORE) exec -d -e SPARK_EXECUTOR_MEMORY=512m -e SPARK_DRIVER_MEMORY=512m spark-master \
	  bash -c "bash /opt/tracelake/spark/submit.sh bronze_ingest > /tmp/bronze_ingest.log 2>&1"
	@echo "follow with: docker compose exec spark-master tail -f /tmp/bronze_ingest.log"
