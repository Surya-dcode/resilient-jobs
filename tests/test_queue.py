import sqlite3
import threading
import time

import pytest

from resjobs import FAILED, QUEUED, RUNNING, SUCCEEDED, LeaseLost, Queue


def noop(ctx, payload):
    return None


@pytest.fixture
def q(queue):
    queue.register("task", noop)
    return queue


def test_file_is_created_lazily_and_uses_wal(db_path):
    q = Queue(db_path)
    assert not db_path.exists()
    q.enqueue("task", {"a": 1})
    assert db_path.exists()
    mode = sqlite3.connect(db_path).execute("PRAGMA journal_mode").fetchone()[0]
    assert mode == "wal"


def test_enqueue_and_claim_records_the_lease(q):
    job_id = q.enqueue("task", {"path": "a.png"}, max_attempts=5)
    before = time.time()
    job = q.claim("worker-1")
    assert job.id == job_id
    assert job.payload == {"path": "a.png"}
    assert job.status == RUNNING
    assert job.attempts == 1
    assert job.max_attempts == 5
    assert job.lease_owner == "worker-1"
    assert job.started_at >= before
    assert job.heartbeat_at == job.started_at
    assert q.claim("worker-2") is None


def test_claim_skips_jobs_without_a_handler_and_delayed_jobs(q):
    q.enqueue("unknown")
    q.enqueue("task", delay=60)
    assert q.claim("w") is None
    assert q.counts()[QUEUED] == 2


def test_claim_order_is_oldest_first(q):
    ids = [q.enqueue("task", i) for i in range(3)]
    assert [q.claim("w").id for _ in ids] == ids


def test_concurrent_claims_never_hand_out_a_job_twice(db_path):
    seed = Queue(db_path)
    seed.register("task", noop)
    total = 200
    for i in range(total):
        seed.enqueue("task", i)

    claimed = []
    lock = threading.Lock()
    start = threading.Barrier(8)

    def grab(n):
        q = Queue(db_path)
        q.register("task", noop)
        start.wait()
        while (job := q.claim(f"w{n}")) is not None:
            with lock:
                claimed.append(job.id)
        q.close()

    threads = [threading.Thread(target=grab, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed) == total
    assert len(set(claimed)) == total


def test_complete_and_fail_are_fenced_by_the_lease(q):
    q.enqueue("task", max_attempts=3)
    old = q.claim("slow-worker")
    # The reaper decides the slow worker is dead and another worker takes over.
    q.reap(stale_after=1, now=time.time() + 60)
    new = q.claim("new-worker", now=time.time() + 120)
    assert new.attempts == 2

    assert q.heartbeat(old) is False
    assert q.complete(old) is False
    assert q.fail(old, "late error") is None
    with pytest.raises(LeaseLost):
        q.save_result(old, "k", 1)

    job = q.get_job(new.id)
    assert job.status == RUNNING
    assert job.lease_owner == "new-worker"
    assert q.complete(new) is True
    assert q.get_job(new.id).status == SUCCEEDED


def test_fail_requeues_with_backoff_then_gives_up(q):
    q.enqueue("task", max_attempts=2)
    job = q.claim("w")
    assert q.fail(job, "Traceback...\nValueError: first") == QUEUED
    queued = q.get_job(job.id)
    assert queued.run_after > time.time() - 0.01
    assert queued.lease_owner is None
    assert "first" in queued.last_error

    job = q.claim("w", now=time.time() + 10)
    assert job.attempts == 2
    assert q.fail(job, "ValueError: second") == FAILED
    failed = q.get_job(job.id)
    assert failed.status == FAILED
    assert failed.finished_at is not None
    assert "second" in failed.last_error


def test_reap_requeues_stale_jobs_and_says_why(q):
    q.enqueue("task", max_attempts=3)
    job = q.claim("dead-worker")
    now = time.time()

    assert q.reap(stale_after=5, now=now) == []  # heartbeat is fresh

    reaped = q.reap(stale_after=5, now=now + 6)
    assert [(r.job_id, r.action) for r in reaped] == [(job.id, "requeued")]
    after = q.get_job(job.id)
    assert after.status == QUEUED
    assert after.attempts == 1
    assert after.lease_owner is None
    assert after.run_after > now + 6
    assert "heartbeat lost" in after.last_error
    assert "dead-worker" in after.last_error
    assert any(kind == "reaped" for _, kind, _ in q.events(job.id))


def test_reap_fails_a_job_that_has_no_attempts_left(q):
    q.enqueue("task", max_attempts=1)
    job = q.claim("dead-worker")
    reaped = q.reap(stale_after=5, now=time.time() + 6)
    assert reaped[0].action == FAILED
    after = q.get_job(job.id)
    assert after.status == FAILED
    assert "heartbeat lost" in after.last_error
    assert "no attempts left" in after.last_error


def test_reap_leaves_jobs_with_fresh_heartbeats_alone(q):
    q.enqueue("task")
    job = q.claim("w")
    later = time.time() + 10
    q.heartbeat(job, now=later)
    assert q.reap(stale_after=5, now=later + 1) == []
    assert q.get_job(job.id).status == RUNNING


def test_save_result_writes_each_key_once(q):
    q.enqueue("task")
    job = q.claim("w")
    assert q.save_result(job, "thumb", {"w": 100}) is True
    assert q.save_result(job, "thumb", {"w": 999}) is False
    assert q.get_result(job.id, "thumb") == {"w": 100}
    assert q.has_result(job.id, "thumb")
    assert not q.has_result(job.id, "other")
    assert q.results(job.id) == {"thumb": {"w": 100}}
    rows = sqlite3.connect(q.path).execute("SELECT COUNT(*) FROM results").fetchone()[0]
    assert rows == 1


def test_results_survive_into_the_next_attempt(q):
    q.enqueue("task", max_attempts=3)
    first = q.claim("w")
    q.save_result(first, "step-0", "done")
    q.fail(first, "crash")
    second = q.claim("w", now=time.time() + 10)
    assert q.has_result(second.id, "step-0")
    assert q.save_result(second, "step-0", "again") is False
    assert q.get_result(second.id, "step-0") == "done"


def test_counts_include_every_status(q):
    assert q.counts() == {QUEUED: 0, RUNNING: 0, SUCCEEDED: 0, FAILED: 0}
    q.enqueue("task")
    q.enqueue("task")
    q.complete(q.claim("w"))
    assert q.counts() == {QUEUED: 1, RUNNING: 0, SUCCEEDED: 1, FAILED: 0}
    assert q.unfinished() == 1


def test_enqueue_rejects_bad_input(q):
    with pytest.raises(ValueError):
        q.enqueue("task", max_attempts=0)
    with pytest.raises(TypeError):
        q.enqueue("task", {"not": object()})


def test_duplicate_handler_names_are_rejected(q):
    with pytest.raises(ValueError):
        q.register("task", lambda ctx, p: None)
