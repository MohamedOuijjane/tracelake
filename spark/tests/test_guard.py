import json
import os
import signal
import subprocess
import time
import uuid
from pathlib import Path

GUARD = Path(__file__).resolve().parents[1] / "guard.sh"


SUBMIT = Path(__file__).resolve().parents[1] / "submit.sh"


def _guard(*args, master_json=None, lock=None):
    env = dict(os.environ)
    env.pop("TRACELAKE_LOOP_LOCK", None)
    if lock is not None:
        env["TRACELAKE_LOOP_LOCK"] = str(lock)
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


def _locked_driver(job, lock_dir):
    """The process pair submit.sh starts when TRACELAKE_LOOP_LOCK is set.

    submit.sh execs "flock -n -E 75 <lock> spark-submit ... jobs/<job>.py": flock holds the lock
    and forks spark-submit as its child, so both command lines name the job.
    """
    return subprocess.Popen(
        [
            "flock",
            "-n",
            "-E",
            "75",
            str(lock_dir),
            "bash",
            "-c",
            "sleep 30; true",
            f"/opt/tracelake/spark/jobs/{job}.py",
        ]
    )


def _lock_is_free(lock_dir):
    return subprocess.run(["flock", "-n", str(lock_dir), "true"], timeout=10).returncode == 0


def _children(pid):
    path = Path(f"/proc/{pid}/task/{pid}/children")
    return [int(child) for child in path.read_text().split()] if path.exists() else []


def _alive(pid):
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except FileNotFoundError:
        return False
    return state != "Z"


def test_stop_ends_flock_and_spark_submit_and_frees_the_loop_lock(tmp_path):
    job = f"job_{uuid.uuid4().hex}"
    lock_dir = tmp_path / "tracelake-loop"
    lock_dir.mkdir()
    flock = _locked_driver(job, lock_dir)
    try:
        deadline = time.monotonic() + 10
        while not _children(flock.pid) and time.monotonic() < deadline:
            time.sleep(0.1)
        submit = _children(flock.pid)
        assert submit, "flock did not start its child"
        assert not _lock_is_free(lock_dir)

        result = _guard("stop", job, "5")

        assert result.returncode == 0, result.stderr
        assert "stopped" in result.stdout
        assert flock.wait(timeout=10) is not None
        assert not any(_alive(pid) for pid in submit)
        assert _lock_is_free(lock_dir)
    finally:
        flock.kill()
        flock.wait()


def test_stop_without_a_driver_is_not_an_error():
    result = _guard("stop", f"job_{uuid.uuid4().hex}")
    assert result.returncode == 0
    assert "is not running" in result.stdout


def _stub_spark_home(tmp_path):
    """A SPARK_HOME whose spark-submit stays up like a real driver until it is stopped."""
    bin_dir = tmp_path / "spark" / "bin"
    bin_dir.mkdir(parents=True)
    stub = bin_dir / "spark-submit"
    stub.write_text("#!/usr/bin/env bash\nsleep 30\ntrue\n")
    stub.chmod(0o755)
    return bin_dir.parent


def _submit(job, spark_home, lock_dir):
    """submit.sh as the Makefile and Airflow start it, in its own process group."""
    env = {**os.environ, "SPARK_HOME": str(spark_home), "TRACELAKE_LOOP_LOCK": str(lock_dir)}
    return subprocess.Popen(["bash", str(SUBMIT), job], env=env, start_new_session=True)


def _wait_for(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.1)
    return False


def _end(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def test_lock_is_unset_without_the_variable():
    result = _guard("lock")
    assert result.returncode == 3
    assert result.stdout.strip() == "unset"


def test_lock_is_free_when_no_job_holds_it(tmp_path):
    result = _guard("lock", lock=tmp_path)
    assert result.returncode == 1
    assert result.stdout.strip() == "free"


def test_pipeline_loop_exits_while_a_batch_job_holds_the_lock_and_lock_names_it(tmp_path):
    # Airflow runs gold_red_metrics under a shared lock: make loop then starts submit.sh
    # pipeline_loop, whose exclusive flock -n gives up at once with exit code 75.
    lock_dir = tmp_path / "tracelake-loop"
    lock_dir.mkdir()
    spark_home = _stub_spark_home(tmp_path)
    batch = _submit("gold_red_metrics", spark_home, lock_dir)
    try:
        assert _wait_for(lambda: _guard("lock", lock=lock_dir).returncode == 0)

        loop = _submit("pipeline_loop", spark_home, lock_dir)
        try:
            assert loop.wait(timeout=10) == 75
        finally:
            _end(loop)

        result = _guard("lock", lock=lock_dir)
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines() == ["held", "gold_red_metrics shared"]
    finally:
        _end(batch)
    assert _guard("lock", lock=lock_dir).stdout.strip() == "free"


def test_lock_names_a_running_pipeline_loop_as_exclusive(tmp_path):
    lock_dir = tmp_path / "tracelake-loop"
    lock_dir.mkdir()
    loop = _submit("pipeline_loop", _stub_spark_home(tmp_path), lock_dir)
    try:
        assert _wait_for(lambda: _guard("lock", lock=lock_dir).returncode == 0)
        assert _guard("lock", lock=lock_dir).stdout.splitlines() == [
            "held",
            "pipeline_loop exclusive",
        ]
    finally:
        _end(loop)
