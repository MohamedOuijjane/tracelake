"""Exercise canonical submission and schema initialization without a live database."""

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    "job", ["pipeline_loop", "silver_spans", "silver_service_calls", "gold_red_metrics"]
)
def test_supported_submission_enables_sync(tmp_path, job):
    executable = tmp_path / "bin" / "spark-submit"
    executable.parent.mkdir()
    executable.write_text('#!/bin/bash\nprintf "%s\\n" "$@"\n')
    executable.chmod(0o755)
    env = {**os.environ, "SPARK_HOME": str(tmp_path)}
    result = subprocess.run(
        ["bash", str(ROOT / "spark/submit.sh"), job],
        env=env,
        text=True,
        capture_output=True,
        check=True,
    )
    assert result.stdout.splitlines()[-2:] == [
        "--hive-metastore-uri",
        "thrift://hive-metastore:9083",
    ]


def test_maintenance_submission_keeps_its_existing_arguments(tmp_path):
    executable = tmp_path / "bin" / "spark-submit"
    executable.parent.mkdir()
    executable.write_text('#!/bin/bash\nprintf "%s\\n" "$@"\n')
    executable.chmod(0o755)
    result = subprocess.run(
        ["bash", str(ROOT / "spark/submit.sh"), "hudi_maintenance", "compact"],
        env={**os.environ, "SPARK_HOME": str(tmp_path)},
        text=True,
        capture_output=True,
        check=True,
    )
    assert "--hive-metastore-uri" not in result.stdout
    assert result.stdout.splitlines()[-1] == "compact"


@pytest.mark.parametrize(
    "state,initialize,expected,initialized",
    [
        ("empty", "true", 0, True),
        ("current", "true", 0, False),
        ("current", "false", 0, False),
        ("empty", "false", 1, False),
        ("error", "true", 9, False),
    ],
)
def test_schema_startup_fails_closed(tmp_path, state, initialize, expected, initialized):
    binary = tmp_path / "bin"
    binary.mkdir()
    java = binary / "java"
    java.write_text(
        '#!/bin/bash\nif [[ "$STATE" == error ]]; then exit 9; fi\nprintf "%s\\n" "$STATE"\n'
    )
    java.chmod(0o755)
    schema = binary / "schematool"
    schema.write_text('#!/bin/bash\nprintf "%s\\n" "$*" >> "$SCHEMA_CALLS"\n')
    schema.chmod(0o755)
    calls = tmp_path / "calls"
    env = {
        **os.environ,
        "PATH": str(binary) + ":" + os.environ["PATH"],
        "HIVE_HOME": str(tmp_path),
        "HIVE_DB_NAME": "unused",
        "HIVE_DB_USER": "unused",
        "HIVE_DB_PASSWORD": "unused",
        "MINIO_ROOT_USER": "unused",
        "MINIO_ROOT_PASSWORD": "unused",
        "INITIALIZE_SCHEMA": initialize,
        "STATE": state,
        "SCHEMA_CALLS": str(calls),
    }
    result = subprocess.run(
        ["bash", str(ROOT / "lakehouse/hive-metastore/start-metastore.sh"), "initialize"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == expected, result.stderr
    recorded = calls.read_text() if calls.exists() else ""
    assert ("-initSchema" in recorded) == initialized
    if expected:
        assert recorded == ""
    else:
        assert "-validate" in recorded


def test_trino_errors_are_reported(monkeypatch):
    import io

    from jobs import lakehouse_verify

    monkeypatch.setattr(
        lakehouse_verify.urllib.request,
        "urlopen",
        lambda *a, **k: io.BytesIO(b'{"error":{"message":"table unavailable"}}'),
    )
    with pytest.raises(RuntimeError, match="table unavailable"):
        lakehouse_verify.query("http://trino:8080", "SELECT 1")


def test_initializer_refuses_existing_outputs_before_any_writer(monkeypatch):
    import sys
    from unittest.mock import MagicMock

    from jobs import lakehouse_verify

    spark = MagicMock()
    monkeypatch.setattr(lakehouse_verify, "get_spark", lambda *a, **k: spark)
    monkeypatch.setattr(sys, "argv", ["lakehouse_verify", "--initialize-empty-outputs"])
    writer = MagicMock()
    monkeypatch.setattr(lakehouse_verify.silver_spans, "run", writer)
    with pytest.raises(RuntimeError, match="output already exists"):
        lakehouse_verify.main()
    writer.assert_not_called()
    spark.read.parquet.assert_not_called()
    spark.stop.assert_called_once()
