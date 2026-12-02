import os
import subprocess
from pathlib import Path

SUBMIT = Path(__file__).resolve().parents[1] / "submit.sh"


def _submit(tmp_path, *args, **env):
    """Run submit.sh with a stub spark-submit that prints its arguments, one per line."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    stub = bin_dir / "spark-submit"
    stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@"\n')
    stub.chmod(0o755)
    result = subprocess.run(
        ["bash", str(SUBMIT), *args],
        env={**os.environ, "SPARK_HOME": str(tmp_path), **env},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.splitlines()


def test_submit_caps_cores_so_bronze_leaves_room_for_batch_jobs(tmp_path):
    argv = _submit(tmp_path, "bronze_ingest")
    assert "spark.cores.max=1" in argv
    assert argv[-1] == "/opt/tracelake/spark/jobs/bronze_ingest.py"


def test_submit_settings_can_be_overridden(tmp_path):
    argv = _submit(
        tmp_path,
        "silver_spans",
        "--date",
        "2026-11-09",
        SPARK_CORES_MAX="2",
        SPARK_EXECUTOR_MEMORY="512m",
    )
    assert "spark.cores.max=2" in argv
    assert "spark.executor.memory=512m" in argv
    assert argv[-3:] == ["/opt/tracelake/spark/jobs/silver_spans.py", "--date", "2026-11-09"]
