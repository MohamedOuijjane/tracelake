# orders

Order service on Spring Boot 3.4 (Java 21) with PostgreSQL through Spring Data JPA. It drives the food order flow.

## Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/actuator/health` | Health check, includes the database |
| POST | `/orders` | Place a food order |
| GET | `/orders/{id}` | Fetch an order |

`POST /orders` calls the other services in this order:

1. `restaurants` `POST /restaurants/{id}/check`: dishes available, total price, preparation time.
2. `payments` `POST /payments`: charge the total.
3. `delivery` `POST /deliveries`: assign a courier, get an ETA.

The order is stored in the `food_orders` table once the restaurant accepts it, then updated after the payment and the delivery.

Example:

```
curl -X POST localhost:8000/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"restaurant_id":"1","items":[{"dish_id":"pz-margherita","quantity":2}],"address":"12 Rue de la Paix"}'
```

| Code | Status | Meaning |
|---|---|---|
| `201` | `CONFIRMED` | Paid, courier assigned, `courier_id` and `eta_minutes` set |
| `409` | `REJECTED` | Business rejection: a dish is unknown or unavailable (restaurants answered `409`) |
| `402` | `PAYMENT_FAILED` | Business rejection: payments declined the card (payments answered `402 DECLINED`) |
| `404` | | Unknown restaurant, nothing stored |
| `400` | | `restaurant_id` or `items` missing, nothing stored |
| `502` | `CHECK_FAILED`, `PAYMENT_ERROR` or `DELIVERY_FAILED` | A dependency failed: it answered `5xx` (or an unexpected `4xx`) or could not be reached |

A `502` body names the failing dependency, for example:

```
{"error":"dependency failed","dependency":"restaurants","detail":"HTTP 503","order_id":42,"status":"CHECK_FAILED"}
```

`detail` is `HTTP <code>` or `connection error: <cause>`. Because the answer is a `5xx`, the orders SERVER span has status `ERROR`, so a failure downstream is visible on orders too. The order row is kept with the status of the step that failed; after `DELIVERY_FAILED` it keeps its `payment_id`.

Payments answers its simulated card declines with `402`, so about 5% of orders end in `402 PAYMENT_FAILED` (`PAYMENT_FAILURE_RATE`), with no `ERROR` span. `502 PAYMENT_ERROR` is left for real payments failures.

Each request also sleeps 5 to 25 ms to simulate validation.

## Telemetry

The OpenTelemetry Java agent instruments Spring MVC (`SERVER` span), JDBC, and the three outgoing `RestClient` calls (`CLIENT` spans). The agent injects the W3C `traceparent` header on each call, so restaurants, payments and delivery join the trace that started at the gateway. Set:

| Variable | Example |
|---|---|
| `OTEL_SERVICE_NAME` | `orders` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4318` |

## Config

| Variable | Default | Value in docker-compose.yml |
|---|---|---|
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/orders` | `jdbc:postgresql://postgres:5432/${ORDERS_DB_NAME}` |
| `SPRING_DATASOURCE_USERNAME` | `orders` | `${ORDERS_DB_USER}` |
| `SPRING_DATASOURCE_PASSWORD` | `orders` | `${ORDERS_DB_PASSWORD}` |
| `RESTAURANTS_URL` | `http://localhost:8003` | `http://restaurants:8080` |
| `PAYMENTS_URL` | `http://localhost:8002` | `http://toxiproxy:8666`, the `payments` proxy used by chaos fault F1 ([loadgen/chaos](../../loadgen/chaos/README.md)) |
| `DELIVERY_URL` | `http://localhost:8004` | `http://delivery:8000` |

The three calls share one JDK HTTP client pinned to HTTP/1.1, with a 2 s connect timeout and a 5 s read timeout. HTTP/1.1 matters: the default HTTP/2 upgrade header made the Python services drop SERVER spans on reused connections.

The service listens on port 8080 inside the network and is not published to the host: call it through the gateway (`localhost:8000/api/orders`) or `make order`.

The schema is created by Hibernate (`ddl-auto: update`). Replace with Flyway before v1.0.
