"""Regression tests for committed batches, live runs and alert delivery."""

import json
from datetime import datetime, timezone
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock

import _common
import _quality
import daily_performance_report as daily
import data_quality
import pytest

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException


def test_bronze_uses_latest_manifest_and_applies_deletions(monkeypatch):
    client = Mock()
    keys = ["otel_traces/_spark_metadata/" + name for name in ("8", "9.compact", "10")]
    monkeypatch.setattr(_quality, "object_keys", lambda *args: keys)

    def entry(path, action):
        return json.dumps(
            {"path": f"s3a://bronze/{path}.parquet", "action": action, "modificationTime": 1000}
        ).encode()

    snapshot = Mock()
    snapshot.iter_lines.return_value = [b"v1", entry("old", "add")]
    delta = Mock()
    delta.iter_lines.return_value = [b"v1", entry("old", "delete"), entry("new", "add")]
    client.get_object.side_effect = [{"Body": snapshot}, {"Body": delta}]
    assert list(_quality.committed_files(client)) == ["new.parquet"]
    assert client.get_object.call_count == 2


def test_bronze_uses_committed_batch_number(monkeypatch):
    client = Mock()
    monkeypatch.setattr(_quality, "object_keys", lambda *args: ["commits/9", "commits/10", ".crc"])
    client.get_object.return_value = {"Body": BytesIO(b'v1\n{}\n{"otel.traces":{"0":22}}')}
    assert _quality.committed_offsets(client) == {0: 22}
    client.get_object.assert_called_once_with(
        Bucket="checkpoints", Key="bronze_otel_traces/offsets/10"
    )


def test_volume_warmup_and_outlier():
    assert not _quality.validate_volume(8, [0, 0])["baseline_ready"]
    with pytest.raises(AirflowFailException):
        _quality.validate_volume(0, [])
    with pytest.raises(AirflowFailException):
        _quality.validate_volume(500, [100, 101, 102])


def test_compaction_counts_only_active_logs_per_partition():
    keys = [
        "date=1/id_0-0-0_002.parquet",
        "date=1/.id_001.log.1_0-0-0",
        "date=1/.id_002.log.1_0-0-0",
        "date=2/.id_001.log.1_0-0-0",
    ]
    assert _quality.pending_logs(keys) == 2


def test_manual_report_uses_today_and_avoids_concurrent_spark(monkeypatch):
    end = datetime(2026, 12, 16, 11, 17, 45, tzinfo=timezone.utc)
    run = SimpleNamespace(run_type="manual", logical_date=end, conf={})
    submit = Mock()
    monkeypatch.setattr(daily, "pipeline_running", lambda: True)
    monkeypatch.setattr(daily, "run_spark_job", submit)
    assert daily.refresh_red_metrics(run, end) == "2026-12-16T11:17:00+00:00"
    submit.assert_not_called()


def test_no_maintenance_while_live_loop_is_registered(monkeypatch):
    master = SimpleNamespace(host="spark://spark-master")
    monkeypatch.setattr(_common.BaseHook, "get_connection", lambda name: master)
    response = BytesIO(b'{"activeapps":[{"name":"bronze_ingest"},{"name":"pipeline_loop"}]}')
    fetch = Mock(return_value=response)
    monkeypatch.setattr(_common, "urlopen", fetch)
    with pytest.raises(AirflowException, match="outside the live pipeline"):
        _common.run_spark_job("hudi_maintenance", ["compact"])
    fetch.assert_called_once_with("http://spark-master:8080/json/", timeout=10)


def test_scheduled_report_skips_empty_day(monkeypatch):
    end = datetime(2026, 12, 16, 6, tzinfo=timezone.utc)
    run = SimpleNamespace(run_type="scheduled", conf={})
    monkeypatch.setattr(daily, "query_trino", lambda sql: [])
    with pytest.raises(AirflowSkipException, match="2026-12-15"):
        daily.refresh_red_metrics(run, end)


def test_scheduled_report_refreshes_previous_day_and_weights_slos(monkeypatch):
    end = datetime(2026, 12, 16, 6, tzinfo=timezone.utc)
    run = SimpleNamespace(run_type="scheduled", conf={})
    submit = Mock()
    monkeypatch.setattr(daily, "pipeline_running", lambda: False)
    monkeypatch.setattr(daily, "run_spark_job", submit)
    monkeypatch.setattr(
        daily, "query_trino", lambda sql: [["orders", 100, 3, 200, 100, 3, 1000, 5]]
    )
    cutoff = daily.refresh_red_metrics(run, end)
    submit.assert_called_once_with("gold_red_metrics", ["--date", "2026-12-15"])
    summary = daily.refresh_slo(cutoff)
    assert summary["date"] == "2026-12-15"
    assert summary["rows"][0][-6:] == pytest.approx([0.97, 3, -2, 0.995, 0.5, 0.5])


def test_quality_failure_is_reported_and_propagated(monkeypatch):
    client = Mock()
    notify = Mock()
    monkeypatch.setattr(data_quality, "minio_client", lambda: client)
    monkeypatch.setattr(data_quality, "publish_failure", notify)
    run = Mock(run_id="manual_test")
    run.get_task_instances.return_value = [
        SimpleNamespace(
            task_id=fn.__name__, state="failed" if fn == _quality.bronze_volume else "success"
        )
        for fn in data_quality.CHECKS
    ]
    ti = Mock()
    ti.xcom_pull.return_value = {"rows": 10}
    with pytest.raises(AirflowFailException, match="bronze_volume"):
        data_quality.publish_results(run, ti)
    body = client.put_object.call_args.kwargs["Body"]
    assert json.loads(body)["failed"] == ["bronze_volume"]
    notify.assert_called_once_with(run.run_id, body)


def test_failed_checks_still_notify_kafka_if_minio_is_down(monkeypatch):
    client = Mock()
    client.put_object.side_effect = OSError("MinIO unavailable")
    notify = Mock()
    monkeypatch.setattr(data_quality, "minio_client", lambda: client)
    monkeypatch.setattr(data_quality, "publish_failure", notify)
    run = Mock(run_id="manual_test")
    run.get_task_instances.return_value = []
    with pytest.raises(OSError, match="MinIO unavailable"):
        data_quality.publish_results(run, Mock())
    notify.assert_called_once()
    assert "bronze_freshness" in json.loads(notify.call_args.args[1])["failed"]
