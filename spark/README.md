# spark

PySpark jobs for the lakehouse. Spark 3.5.5, Scala 2.12, Hudi 1.0.2.

| Job | Mode | Input | Output |
|---|---|---|---|
| [bronze_ingest.py](jobs/bronze_ingest.py) | Structured Streaming | Kafka `otel.traces` | `s3a://bronze/otel_traces` |
| [silver_spans.py](jobs/silver_spans.py) | batch | Bronze | `s3a://silver/spans` (Hudi MoR) |
| [silver_service_calls.py](jobs/silver_service_calls.py) | batch | Silver spans | `s3a://silver/service_calls` (Hudi MoR) |
| [gold_red_metrics.py](jobs/gold_red_metrics.py) | batch | Silver spans | `s3a://gold/red_metrics` |
| [anomaly_detection.py](jobs/anomaly_detection.py) | batch, MLlib | Gold RED | Kafka `alerts` |
| [root_cause.py](jobs/root_cause.py) | batch | Silver service calls | Ranked candidates as JSON on stdout |

The anomaly job trains on historical RED metrics and scores the last 15 completed
minutes. It fits one KMeans model per service with at least `--k` distinct feature
vectors and saves it under `--model-path/<service>`. The z-score baseline uses
at least two historical minutes per service. Alerts carry a `detector` value
of `kmeans` or `zscore`, with separate `--threshold` and `--z-threshold` options.

The root-cause job compares the latest minute with the preceding 15 minutes.
It looks for increases in caller p95 latency, caller-to-server latency overhead,
or callee error rate. Candidates farther downstream take priority over affected
callers. Pass `--end` with a timezone-aware timestamp to replay a window.

For a live evaluation, collect the JSON result lines from recurring
`root_cause` runs during the experiment. Use the incident log after healing
the faults. The evaluator counts correct service alerts for precision and
detected fault incidents for recall. Delay uses the first matching alert's
emission time. F5 alerts count as false positives. Use `--grace-seconds` to
allow delayed processing of a window that overlaps the fault.
Save the detection output as `detections.jsonl` alongside `incidents.csv`
and run the evaluator from that directory.

```bash
cd loadgen/chaos
python ../../spark/jobs/evaluate_incidents.py --grace-seconds 60
```

[common/spark_session.py](common/spark_session.py) builds every session with the Hudi, Kafka and S3A settings. Change versions there and in [submit.sh](submit.sh) together.

## Run on the local cluster

```
make up
make topics
make bronze                     # starts the streaming job in the background
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh silver_spans
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh silver_service_calls
docker compose exec spark-master bash /opt/tracelake/spark/submit.sh root_cause
```

`submit.sh` resolves the Kafka, Hudi and S3A packages into `/tmp/.ivy2`, which is the `spark-ivy` docker volume shared by `spark-master` and `spark-worker`. The first job after a new volume downloads them (about 860 MB, around 5 minutes); later starts read them from the volume, even after `make down` or a rebuild. `make clean` removes the volume.

## Tests

Tests run Spark in local mode without Hudi or S3 jars. Java 17 is required.

```
pip install -r requirements.txt
pytest -q
```
