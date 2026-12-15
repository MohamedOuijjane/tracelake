# restaurants

Restaurant service in Go (1.23, standard library router). Menus are static and kept in memory.

## Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/health` | Health check (not traced) |
| GET | `/restaurants/{id}/menu` | Menu of a restaurant, `404` if unknown |
| POST | `/restaurants/{id}/check` | Check that dishes are available and estimate the preparation time |

Restaurants `1` to `4` exist. Each menu has one dish marked unavailable, so some orders are refused.

Check request, with the service started locally (`go run .`, port 8080):

```
curl -X POST localhost:8080/restaurants/1/check \
  -H 'Content-Type: application/json' \
  -d '{"items":[{"dish_id":"pz-margherita","quantity":2}]}'
```

Response `200`:

```
{"restaurant_id":"1","available":true,"total":19,"preparation_minutes":14}
```

| Code | Endpoint | Meaning |
|---|---|---|
| `200` | menu, check | Menu, or dishes available with `total` and `preparation_minutes` |
| `400` | check | Body is not valid JSON or has no `items` |
| `404` | menu, check | Unknown restaurant |
| `409` | check | A dish is unknown, unavailable or has a quantity of 0 or less; `unavailable` lists them |
| `503` | menu, check | Only while chaos fault F2 is on, see below |

`orders` calls `check` first when an order is placed and turns a `409` into its own `409 REJECTED`.

The service listens on port 8080 inside the network and is not published to the host. From the host, read a menu through the gateway: `curl localhost:8000/api/menu/1`.

Each request sleeps a few tens of milliseconds to simulate the restaurant backend.

## Fault injection (chaos F2)

When `CHAOS_ENABLED=true` (set in `docker-compose.yml`), the service also serves an internal admin endpoint. It is not published to the host and the gateway does not route `/admin`, so only containers on the docker network can reach it.

| Method | Path | Description |
|---|---|---|
| POST | `/admin/fault` | Set the error rate, body `{"error_rate": 0.3}` (0 to 1) |
| DELETE | `/admin/fault` | Clear the fault (error rate 0) |
| GET | `/admin/fault` | Show the current error rate |

`POST` answers `400` when `error_rate` is missing or outside 0 to 1, and other methods answer `405`.

While the error rate is above 0, that share of the `menu` and `check` requests answers `503` with `{"error":"injected fault F2"}`. The SERVER span of a failed request has status `ERROR` with description `injected fault F2` and the attribute `chaos.fault=F2`. `/health` is never affected.

A failed request gets its SERVER span from a small layer in front of `otelhttp` ([fault.go](fault.go)): `otelhttp` sets the span status from the response code after the handler returns and would replace the description with an empty one. The span keeps the route name and continues the caller's trace.

`make chaos FAULT=F2` and `make heal` drive this endpoint, see [loadgen/chaos](../../loadgen/chaos/README.md).

## Telemetry

Go has no runtime agent, so the service sets up the OTel SDK in `initTracer` and wraps each business route with `otelhttp`, which emits a `SERVER` span named after the route and reads the W3C `traceparent` header sent by `orders`.

`initMeter` sets up an OTLP `MeterProvider` with a periodic reader, so `otelhttp` also records its HTTP server metrics per route: `http.server.duration` (milliseconds), `http.server.request.size` and `http.server.response.size`. The collector sends them to the `otel.metrics` topic. The `503` answers of chaos fault F2 skip `otelhttp` (see above), so they appear in the traces but not in these metrics.

The SDK reads standard env vars:

| Variable | Example |
|---|---|
| `OTEL_SERVICE_NAME` | `restaurants` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4318` |
| `OTEL_METRIC_EXPORT_INTERVAL` | `15000` (milliseconds between two metric exports) |

## Run locally

```
go run .
curl localhost:8080/restaurants/1/menu
```
