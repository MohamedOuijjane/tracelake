"""pipeline_loop wiring, with the Spark jobs replaced by stubs."""

import argparse
import os
from unittest import mock

import pytest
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


def test_data_dir_is_created_for_its_owner_only(tmp_path):
    base = pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    assert os.stat(base).st_mode & 0o777 == 0o700
    # An existing directory with wider rights is set back to owner only.
    os.chmod(base, 0o777)
    pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    assert os.stat(base).st_mode & 0o777 == 0o700


@pytest.mark.parametrize("name", ["../elsewhere", "/tmp", "loop/../../x"])
def test_data_dir_outside_the_root_is_refused(tmp_path, name):
    with pytest.raises(ValueError, match="--data-dir must stay inside"):
        pipeline_loop.prepare_data_dir(name, str(tmp_path / "root"))
    assert not (tmp_path / "elsewhere").exists()


def test_data_dir_may_be_nested_in_the_root(tmp_path):
    base = pipeline_loop.prepare_data_dir("runs/f1", str(tmp_path))
    assert base == f"{tmp_path}/runs/f1"


def test_detections_stay_inside_the_data_dir(tmp_path):
    base = pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    assert pipeline_loop.detections_file(base, "detections.jsonl") == f"{base}/detections.jsonl"
    assert pipeline_loop.detections_file(base, "runs/../f1.jsonl") == f"{base}/f1.jsonl"
    # An absolute path inside the base is accepted too.
    assert pipeline_loop.detections_file(base, f"{base}/f5.jsonl") == f"{base}/f5.jsonl"


@pytest.mark.parametrize(
    "name", ["../detections.jsonl", "/tmp/detections.jsonl", "a/../../x.jsonl", ".", ""]
)
def test_detections_outside_the_data_dir_are_refused(tmp_path, name):
    base = pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    with pytest.raises(ValueError, match="inside"):
        pipeline_loop.detections_file(base, name)


def test_a_link_out_of_the_data_dir_is_refused(tmp_path):
    base = pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    os.symlink(tmp_path / "elsewhere.jsonl", f"{base}/detections.jsonl")
    with pytest.raises(ValueError, match="inside"):
        pipeline_loop.detections_file(base, "detections.jsonl")


def test_append_line_creates_an_owner_only_file(tmp_path):
    base = pipeline_loop.prepare_data_dir("loop", str(tmp_path))
    path = pipeline_loop.detections_file(base, "detections.jsonl")
    pipeline_loop.append_line(path, '{"cycle": 1}')
    pipeline_loop.append_line(path, '{"cycle": 2}')
    assert open(path, encoding="utf-8").read().splitlines() == ['{"cycle": 1}', '{"cycle": 2}']
    assert os.stat(path).st_mode & 0o777 == 0o600
