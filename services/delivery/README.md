# delivery

Delivery service on FastAPI (Python 3.12). It assigns a courier to a paid order and estimates when the food arrives.

## Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check |
| POST | `/deliveries` | Assign a courier, returns `201` with the courier id and ETA |

The service is internal: it listens on port 8000 inside the network, is not published to the host and is not routed by the gateway. Call it from another container, for example:

```
docker compose exec -T orders curl -s -X POST http://delivery:8000/deliveries \
  -H 'Content-Type: application/json' \
  -d '{"order_id":1,"restaurant_id":"1","preparation_minutes":14,"address":"12 Rue de la Paix"}'
```

```
{"delivery_id":"...","order_id":1,"courier_id":"courier-017","eta_minutes":31,"status":"ASSIGNED"}
```

The ETA is the longer of the preparation time and the courier's ride to the restaurant, plus the ride to the customer. `orders` calls this endpoint after the payment succeeds.

An invalid body (for example a negative `preparation_minutes`) answers `422`. If delivery fails or cannot be reached, `orders` answers `502` with status `DELIVERY_FAILED`.

## Telemetry

Started with `opentelemetry-instrument`. FastAPI is instrumented automatically and emits a `SERVER` span that continues the W3C `traceparent` sent by `orders`. Set:

| Variable | Example |
|---|---|
| `OTEL_SERVICE_NAME` | `delivery` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4318` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` |

## Run locally

```
pip install -r requirements.txt
uvicorn app.main:app --port 8004
```
