import json
import os
import subprocess
import uuid
from pathlib import Path

GUARD = Path(__file__).resolve().parents[1] / "guard.sh"


def _guard(*args, master_json=None):
    env = dict(os.environ)
    if master_json is not None:
        env["SPARK_MASTER_JSON"] = master_json.as_uri()
    return subprocess.run(
        ["bash", str(GUARD), *args], env=env, capture_output=True, text=True, timeout=60
    )


def _master(tmp_path, apps):
    path = tmp_path / "master.json"
    path.write_text(json.dumps({"activeapps": apps}))
    return path


def _fake_driver(job):
    """A process whose command line names spark/jobs/<job>.py, like a client mode driver.

    "; true" keeps bash alive: with a single command bash would exec sleep and drop the name.
    """
    return subprocess.Popen(["bash", "-c", "sleep 30; true", f"/opt/tracelake/spark/jobs/{job}.py"])


def test_running_is_false_without_a_driver():
    assert _guard("running", f"job_{uuid.uuid4().hex}").returncode == 1


def test_running_sees_the_driver_process():
    job = f"job_{uuid.uuid4().hex}"
    driver = _fake_driver(job)
    try:
        assert _guard("running", job).returncode == 0
    finally:
        driver.kill()
        driver.wait()


def test_running_does_not_match_a_longer_job_name():
    job = f"job_{uuid.uuid4().hex}"
    driver = _fake_driver(job + "_other")
    try:
        assert _guard("running", job).returncode == 1
    finally:
        driver.kill()
        driver.wait()


def test_wait_executor_returns_once_the_application_has_cores(tmp_path):
    job = f"job_{uuid.uuid4().hex}"
    master = _master(tmp_path, [{"name": job, "state": "RUNNING", "cores": 1}])
    result = _guard("wait-executor", job, "30", master_json=master)
    assert result.returncode == 0, result.stderr
    assert "has an executor" in result.stdout


def test_wait_executor_fails_when_the_driver_is_gone(tmp_path):
    # Registered with no core and no driver process: the job died while resolving packages.
    job = f"job_{uuid.uuid4().hex}"
    master = _master(tmp_path, [{"name": job, "state": "RUNNING", "cores": 0}])
    result = _guard("wait-executor", job, "30", master_json=master)
    assert result.returncode == 1
    assert "stopped before it got an executor" in result.stderr


def test_wait_executor_times_out_while_the_driver_waits(tmp_path):
    job = f"job_{uuid.uuid4().hex}"
    master = _master(tmp_path, [{"name": "bronze_ingest", "state": "RUNNING", "cores": 1}])
    driver = _fake_driver(job)
    try:
        result = _guard("wait-executor", job, "0", master_json=master)
    finally:
        driver.kill()
        driver.wait()
    assert result.returncode == 1
    assert "no executor after 0 s" in result.stderr


def test_stop_ends_every_process_of_the_job():
    job = f"job_{uuid.uuid4().hex}"
    drivers = [_fake_driver(job), _fake_driver(job)]
    other = _fake_driver(job + "_other")
    try:
        result = _guard("stop", job, "5")
        assert result.returncode == 0, result.stderr
        assert "stopped" in result.stdout
        for driver in drivers:
            assert driver.wait(timeout=10) is not None
        assert other.poll() is None
    finally:
        for process in [*drivers, other]:
            process.kill()
            process.wait()


def test_stop_kills_a_job_that_ignores_term():
    job = f"job_{uuid.uuid4().hex}"
    stubborn = subprocess.Popen(
        ["bash", "-c", "trap '' TERM; sleep 30; true", f"/opt/tracelake/spark/jobs/{job}.py"]
    )
    try:
        result = _guard("stop", job, "1")
        assert result.returncode == 0, result.stderr
        assert "sending KILL" in result.stderr
        assert stubborn.wait(timeout=10) is not None
    finally:
        stubborn.kill()
        stubborn.wait()


def test_stop_without_a_driver_is_not_an_error():
    result = _guard("stop", f"job_{uuid.uuid4().hex}")
    assert result.returncode == 0
    assert "is not running" in result.stdout
