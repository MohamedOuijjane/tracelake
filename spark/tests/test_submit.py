import os
import subprocess
from pathlib import Path

from common.spark_session import HUDI_VERSION, SCALA_VERSION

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
    assert "spark.executor.memory=768m" in argv
    assert argv[-1] == "/opt/tracelake/spark/jobs/bronze_ingest.py"


def test_submit_settings_can_be_overridden(tmp_path):
    argv = _submit(
        tmp_path,
        "silver_spans",
        "--date",
        "2026-11-09",
        SPARK_CORES_MAX="2",
        SPARK_EXECUTOR_MEMORY="1g",
    )
    assert "spark.cores.max=2" in argv
    assert "spark.executor.memory=1g" in argv
    assert argv[-5:] == [
        "/opt/tracelake/spark/jobs/silver_spans.py",
        "--hive-metastore-uri",
        "thrift://hive-metastore:9083",
        "--date",
        "2026-11-09",
    ]


def test_submit_puts_the_hudi_bundle_on_the_class_path(tmp_path):
    argv = _submit(tmp_path, "gold_red_metrics")
    jar = f"/tmp/.ivy2/jars/org.apache.hudi_hudi-spark3.5-bundle_{SCALA_VERSION}-{HUDI_VERSION}.jar"
    assert f"spark.driver.extraClassPath={jar}" in argv
    assert f"spark.executor.extraClassPath={jar}" in argv
    packages = argv[argv.index("--packages") + 1]
    assert f"hudi-spark3.5-bundle_{SCALA_VERSION}:{HUDI_VERSION}" in packages
