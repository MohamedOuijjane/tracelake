# Grafana

Grafana reads Hudi through the provisioned Trino data source. The service overview shows request volume, error rate and p95 latency.

## Service anomaly alert

The provisioned rule checks the last two completed UTC minutes every minute. It uses `hudi.gold.red_metrics` to list active services and counts the distinct abnormal minutes in `hudi.gold.anomalies` for each service. The anomaly table needs `service` and a UTC `minute` timestamp. Several detections within one minute count once. A service with current metrics and zero recent anomalies gets a zero so its alert can resolve.

The rule starts paused for the integration run. Set `isPaused` to `false` in [anomalies.yaml](provisioning/alerting/anomalies.yaml) and reload alerting provisioning once Trino can query both tables. In **Alerting → Alert rules**, check that the alert names the affected service after the fault is injected. After the fault is removed and the abnormal minutes leave the window, verify the alert resolves. Use a team contact point with resolved notifications enabled to check delivery.
