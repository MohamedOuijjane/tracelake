# samples

`otel-traces-sample.jsonl` holds 200 messages taken from the `otel.traces` topic while k6 was running against the full profile: 330 spans of 58 traces, from the five services (gateway, orders, restaurants, payments, delivery), with SERVER, CLIENT and INTERNAL spans.

Format: one OTLP JSON `ExportTraceServiceRequest` per line, as written by the collector. Spans are grouped by `resourceSpans` and `scopeSpans`, and the service name is in the `service.name` resource attribute.

`otel-metrics-sample.jsonl` holds 5 messages taken from the `otel.metrics` topic with k6 running against `make demo-lite`, chosen so the five services are in it. Format: one OTLP JSON `ExportMetricsServiceRequest` per line (`resourceMetrics`, then `scopeMetrics`, then `metrics` with `sum`, `gauge` or `histogram` data points). No job reads it yet. The metric names per service are listed in [docs/architecture.md](../../docs/architecture.md#metrics).

The span fields we keep after flattening are defined in [contracts/span.avsc](../../contracts/span.avsc).

The Spark tests read it to check the jobs on real data without starting the whole platform: [test_bronze.py](../../spark/tests/test_bronze.py) (every message stays in Bronze, none goes to the DLQ) and [test_silver_sample.py](../../spark/tests/test_silver_sample.py) (every span parses into the contract, and Gold counts SERVER spans only).

Regenerate it with the full profile and k6 running. It takes the next 200 messages, so every current service is in it:

```
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic otel.traces \
  --max-messages 200 --timeout-ms 60000 \
  > kafka/samples/otel-traces-sample.jsonl
```
