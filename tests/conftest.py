import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from resjobs import Queue

TESTS_DIR = Path(__file__).parent


def wait_for(condition, timeout=10.0, interval=0.02, message="condition not met"):
    """Poll ``condition`` until it returns something truthy, then return that."""
    deadline = time.monotonic() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout}s: {message}")
        time.sleep(interval)


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "jobs.db"


@pytest.fixture
def queue(db_path):
    q = Queue(db_path, backoff_base=0.01, backoff_cap=0.05)
    yield q
    q.close()


@pytest.fixture
def log_path(tmp_path):
    return tmp_path / "runs.log"


def read_log(path):
    if not path.exists():
        return []
    return [line.split() for line in path.read_text().splitlines() if line]


@pytest.fixture
def spawn_worker(tmp_path, db_path, log_path):
    """Start ``resjobs worker`` in a subprocess using the handlers in jobtasks.py."""
    procs = []

    def spawn(*extra):
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join([str(TESTS_DIR), env.get("PYTHONPATH", "")])
        env["RESJOBS_TEST_LOG"] = str(log_path)
        stderr = open(tmp_path / f"worker-{len(procs)}.log", "wb")  # noqa: SIM115
        cmd = [
            sys.executable, "-m", "resjobs", "worker",
            "--db", str(db_path),
            "--module", "jobtasks",
            "--poll-interval", "0.05",
            *extra,
        ]  # fmt: skip
        proc = subprocess.Popen(cmd, env=env, stdout=stderr, stderr=subprocess.STDOUT)
        procs.append((proc, stderr))
        return proc

    yield spawn

    for proc, stderr in procs:
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
            proc.wait()
        stderr.close()
