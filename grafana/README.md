# Grafana

Grafana reads Hudi through the provisioned Trino data source. The service overview shows request volume, error rate and p95 latency.

## Availability and error-budget burn rate

The **Reliability** dashboard calculates availability and burn rate from the request and error counts in `hudi.gold.red_metrics`. It shows one row per service and window (1 h, 6 h, 24 h, and 30 days). Each window ends at the dashboard's selected end time rounded down to the minute in UTC, so the query excludes the partial minute at that boundary.

The demo availability SLO is **99% successful requests** for each of `gateway`, `orders`, `payments`, `restaurants`, and `delivery`. To adjust a service target, edit its entry in `service_slos` in [the dashboard query](dashboards/reliability.json). The targets use basis points (99% is `9900`). The query sums requests and errors before calculating the observed error rate. A service with 3 errors out of 100 requests has a 3% error rate and burns its 1% budget at **3×**. With no requests in the window, availability, budget remaining, and burn rate are blank.

## Service anomaly alert

The provisioned rule checks the last two completed UTC minutes every minute. It uses `hudi.gold.red_metrics` to list active services and counts the distinct abnormal minutes in `hudi.gold.anomalies` for each service. The anomaly table needs `service` and a UTC `minute` timestamp. Several detections within one minute count once. A service with current metrics and zero recent anomalies gets a zero so its alert can resolve.

The rule starts paused for the integration run. Set `isPaused` to `false` in [anomalies.yaml](provisioning/alerting/anomalies.yaml) and reload alerting provisioning once Trino can query both tables. In **Alerting → Alert rules**, check that the alert names the affected service after the fault is injected. After the fault is removed and the abnormal minutes leave the window, verify the alert resolves. Use a team contact point with resolved notifications enabled to check delivery.
