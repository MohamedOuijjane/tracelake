"""pipeline_loop wiring, with the Spark jobs replaced by stubs."""

import argparse
from unittest import mock

from jobs import pipeline_loop

URI = "thrift://lakehouse-metastore:9083"


def _args(**overrides):
    values = {
        "since_minutes": 5,
        "bronze": "s3a://bronze/otel_traces",
        "spans": "s3a://silver/spans",
        "quarantine": "s3a://silver/quarantine/spans",
        "calls": "s3a://silver/service_calls",
        "red": "s3a://gold/red_metrics",
        "model_path": "s3a://gold/models/red_kmeans",
        "train_days": 7,
        "k": 4,
        "threshold": 3.0,
        "z_threshold": 3.0,
        "bootstrap": "kafka:9092",
        "alerts_topic": "alerts",
        "hive_metastore_uri": URI,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def test_cycle_passes_the_metastore_uri_to_every_table_writer():
    with (
        mock.patch.object(pipeline_loop.silver_spans, "run") as spans,
        mock.patch.object(pipeline_loop.silver_service_calls, "run") as calls,
        mock.patch.object(pipeline_loop.gold_red_metrics, "run") as gold,
        mock.patch.object(pipeline_loop.anomaly_detection, "detect"),
        mock.patch.object(pipeline_loop.anomaly_detection, "publish", return_value=0),
        mock.patch.object(pipeline_loop.root_cause, "run", return_value={"root_cause": None}),
    ):
        result = pipeline_loop.cycle(mock.MagicMock(), _args())
    for job in (spans, calls, gold):
        assert job.call_args.args[-1] == URI
    assert result["alerts_published"] == 0
