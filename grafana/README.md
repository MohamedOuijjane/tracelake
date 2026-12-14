# Grafana

Grafana reads Hudi through the provisioned Trino data source. The service overview shows request volume, error rate and p95 latency.

## Availability and error-budget burn rate

The **Reliability** dashboard calculates availability and burn rate from the request and error counts in `hudi.gold.red_metrics`. It shows one row per service and window (1 h, 6 h, 24 h, and 30 days). Each window ends at the dashboard's selected end time rounded down to the minute in UTC, so the query excludes the partial minute at that boundary.

The demo availability SLO is **99% successful requests** for each of `gateway`, `orders`, `payments`, `restaurants`, and `delivery`. To adjust a service target, edit its entry in `service_slos` in [the dashboard query](dashboards/reliability.json). The targets use basis points (99% is `9900`). The query sums requests and errors before calculating the observed error rate. A service with 3 errors out of 100 requests has a 3% error rate and burns its 1% budget at **3×**. With no requests in the window, availability, budget remaining, and burn rate are blank.

## Service anomaly alert

The [provisioned rule](provisioning/alerting/anomalies.yaml) is enabled and evaluates every minute. Spark can run several minutes behind the clock. The rule uses the latest UTC minute in `hudi.gold.red_metrics` as an exclusive upper bound, just like the detector. It checks the two minutes immediately before that bound. Both must have a matching row in `hudi.gold.anomalies` for the same service. Multiple detectors in one minute count once.

In **Alerting → Alert rules → TraceLake service anomaly**, watch the affected service change from Normal to Alerting and back as normal data replaces the fault. A delay between orders and payments can affect `orders` and `gateway` while the root cause is `payments`. A missing table can cause Error during startup. No recent RED data within ten minutes gives No Data. External delivery requires a configured contact point and notification policy.
