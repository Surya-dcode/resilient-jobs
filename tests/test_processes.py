"""Workers in separate processes, including one that is killed with SIGKILL."""

import os
import signal
import sqlite3
import time
from collections import Counter

import pytest
from conftest import read_log, wait_for

from resjobs import QUEUED, RUNNING, SUCCEEDED, Queue

pytestmark = pytest.mark.skipif(os.name != "posix", reason="uses POSIX signals")


@pytest.fixture
def q(db_path):
    queue = Queue(db_path, backoff_base=0.05, backoff_cap=0.2)
    yield queue
    queue.close()


def test_worker_processes_run_each_job_exactly_once(q, spawn_worker, log_path):
    ids = [q.enqueue("quick", {"sleep": 0.05}) for _ in range(60)]
    procs = [spawn_worker("--concurrency", "2", "--until-empty") for _ in range(3)]
    for proc in procs:
        assert proc.wait(timeout=30) == 0

    runs = [line for line in read_log(log_path) if line[0] == "run"]
    per_job = Counter(int(job_id) for _, job_id, _, _ in runs)
    assert sorted(per_job) == ids
    assert set(per_job.values()) == {1}
    assert len({pid for *_, pid in runs}) >= 2, "expected more than one process to take jobs"
    assert q.counts()[SUCCEEDED] == len(ids)
    assert all(job.attempts == 1 for job in q.jobs())


def test_job_survives_kill_9_and_resumes_without_duplicate_results(q, spawn_worker, log_path):
    steps = 5
    job_id = q.enqueue("slow_steps", {"steps": steps, "delay": 0.4}, max_attempts=3)
    timing = ["--heartbeat-interval", "0.2", "--stale-after", "1.0"]

    first = spawn_worker(*timing)
    wait_for(
        lambda: len(q.results(job_id)) >= 2, timeout=15, message="first worker made no progress"
    )
    first.send_signal(signal.SIGKILL)
    first.wait(timeout=5)
    assert first.returncode == -signal.SIGKILL

    crashed = q.get_job(job_id)
    assert crashed.status == RUNNING
    assert crashed.attempts == 1
    saved_before_crash = set(q.results(job_id))
    assert 2 <= len(saved_before_crash) < steps

    # Nothing sends heartbeats any more. Once stale_after passes, reap.
    reaped = wait_for(lambda: q.reap(stale_after=1.0), timeout=5, message="job never went stale")
    assert [(r.job_id, r.action) for r in reaped] == [(job_id, "requeued")]
    assert "heartbeat lost" in q.get_job(job_id).last_error

    second = spawn_worker(*timing, "--until-empty")
    assert second.wait(timeout=20) == 0

    job = q.get_job(job_id)
    assert job.status == SUCCEEDED
    assert job.attempts == 2

    # Every result key exists exactly once, in the database and in the log.
    sql = "SELECT key, COUNT(*) FROM results WHERE job_id = ? GROUP BY key"
    rows = sqlite3.connect(q.path).execute(sql, (job_id,)).fetchall()
    assert dict(rows) == {f"step-{i}": 1 for i in range(steps)}
    log = read_log(log_path)
    saved = Counter(line[1] for line in log if line[0] == "saved")
    assert saved == Counter({f"step-{i}": 1 for i in range(steps)})

    # The second attempt skipped the steps the first one had finished.
    skipped = {key for kind, key, attempt in log if kind == "skip" and attempt == "2"}
    assert skipped == saved_before_crash
    results = q.results(job_id)
    assert {k for k, v in results.items() if v["attempt"] == 1} == saved_before_crash


def test_sigterm_finishes_the_current_job_then_exits(q, spawn_worker, log_path):
    first = q.enqueue("quick", {"sleep": 1.5})
    second = q.enqueue("quick", {"sleep": 0.0})
    proc = spawn_worker("--concurrency", "1", "--grace", "10")

    wait_for(lambda: any(line[0] == "run" for line in read_log(log_path)), timeout=10)
    t0 = time.monotonic()
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=10) == 0
    assert time.monotonic() - t0 >= 1.0, "worker exited before the job could finish"

    assert q.get_job(first).status == SUCCEEDED
    assert ["done", str(first), "1", str(proc.pid)] in read_log(log_path)
    waiting = q.get_job(second)
    assert waiting.status == QUEUED
    assert waiting.attempts == 0
