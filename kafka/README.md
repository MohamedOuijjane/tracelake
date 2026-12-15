# kafka

Single Kafka 3.9.1 broker in KRaft mode (no ZooKeeper). Auto topic creation is off, so topics come from [create-topics.sh](create-topics.sh), run by the `kafka-init` job at startup and by `make topics`.

| Topic | Partitions | Retention | Producer |
|---|---|---|---|
| `otel.traces` | 6 | 3 days | OTel Collector |
| `otel.traces.dlq` | 3 | 7 days | `bronze_ingest.py`: `otel.traces` messages it cannot parse |
| `otel.metrics` | 3 | 3 days | OTel Collector: OTLP metrics of the five services, every 15 s. Not read by Spark yet |
| `otel.logs` | 3 | 1 day | OTel Collector |
| `alerts` | 1 | 7 days | `anomaly_detection.py` and failed Airflow `data_quality` checks |

Read a few metric messages, with the stack and k6 running:

```
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic otel.metrics --max-messages 3
```

`make seed` pushes sample OTLP JSON spans to `otel.traces` with [seed-sample-spans.sh](seed-sample-spans.sh), useful with the `core` profile only.

## Dead letter topic

`otel.traces.dlq` is meant to hold the `otel.traces` messages that the Spark jobs cannot parse, with the error reason, so one bad record does not stop the stream and it can be inspected and replayed.

The Bronze job (`spark/jobs/bronze_ingest.py`) writes here every message that is empty, not valid JSON, or a JSON object without a `resourceSpans` array, and keeps it out of Bronze. Spans that parse but break the span contract are a different case: the Silver job writes them to `s3a://silver/quarantine/spans` (Parquet).

Each message is one JSON object, keyed like the original message:

| Field | Content |
|---|---|
| `value` | Original message value, as a string |
| `error` | Why parsing failed: `empty message`, `not valid JSON` or `no resourceSpans array` |
| `source_topic` | Topic the message came from, `otel.traces` |
| `source_partition` | Partition of the original message |
| `source_offset` | Offset of the original message |
| `timestamp` | When the job rejected it, UTC ISO 8601 |

This folder only creates the topic. Writing to it belongs to the processing layer (`spark/`).

| Command | What it does |
|---|---|
| `make bad-message` | Sends one non JSON message to `otel.traces` to exercise the DLQ path |
| `make dlq-peek` | Prints the last 10 messages of `otel.traces.dlq`, with their timestamps, using [dlq-peek.sh](dlq-peek.sh). Needs the Bronze job running (`make bronze`) |

Browse topics and messages in Kafka UI at http://localhost:8085 (cluster `tracelake`, full profile). Host clients connect to `localhost:9094`, containers to `kafka:9092`.

Read from the command line:

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic otel.traces --max-messages 1
```
