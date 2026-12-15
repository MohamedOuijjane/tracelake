# otel

OpenTelemetry Collector (contrib 0.120.0) config and image.

| Port | Purpose |
|---|---|
| 4317 | OTLP gRPC |
| 4318 | OTLP HTTP (services use this) |
| 13133 | health_check extension |

Pipelines:

| Signal | Kafka topic | Encoding |
|---|---|---|
| traces | `otel.traces` | `otlp_json` |
| metrics | `otel.metrics` | `otlp_json` |
| logs | `otel.logs` | `otlp_json` |

Each Kafka message is one OTLP export request (`resourceSpans`, `resourceMetrics` or `resourceLogs`) serialized as JSON.

The traces exporter sets `partition_traces_by_id: true`: each message is keyed by trace id, so all spans of one trace land in the same `otel.traces` partition. Every pipeline runs `memory_limiter` then `batch` (512 spans or 2 s) before Kafka.

Services export metrics every 15 s (`OTEL_METRIC_EXPORT_INTERVAL=15000` in `docker-compose.yml`, read by the Java agent, the Python distro and the Go SDK of restaurants). No Spark job reads `otel.metrics` yet.

Services send OTLP over HTTP to `http://otel-collector:4318` and propagate W3C trace context (`OTEL_PROPAGATORS=tracecontext,baggage`, set for all services in `docker-compose.yml`). The image adds a static `wget` for the Docker healthcheck on port 13133.

Validate the config:

```
docker run --rm -v "$PWD/otel:/cfg" otel/opentelemetry-collector-contrib:0.120.0 validate --config=/cfg/collector-config.yaml
```
