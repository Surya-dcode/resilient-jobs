import threading
import time
from collections import Counter

import pytest
from conftest import wait_for

from resjobs import FAILED, QUEUED, RUNNING, SUCCEEDED, Queue, Worker
from resjobs.worker import SHUTDOWN_REASON

FAST = {"poll_interval": 0.01, "heartbeat_interval": 0.5, "stale_after": 5.0}


def start_in_thread(worker, **kwargs):
    thread = threading.Thread(target=worker.run, kwargs=kwargs, daemon=True)
    thread.start()
    return thread


def test_threaded_workers_run_each_job_exactly_once(db_path):
    runs = Counter()
    lock = threading.Lock()

    def make_queue():
        q = Queue(db_path)

        @q.handler("count")
        def count(ctx, payload):
            with lock:
                runs[ctx.job_id] += 1
            time.sleep(0.001)

        return q

    producer = make_queue()
    ids = [producer.enqueue("count", i) for i in range(150)]

    workers = [Worker(make_queue(), concurrency=4, **FAST) for _ in range(3)]
    threads = [start_in_thread(w, until_empty=True) for w in workers]
    for t in threads:
        t.join(timeout=30)
        assert not t.is_alive()

    assert sorted(runs) == ids
    assert set(runs.values()) == {1}
    assert producer.counts()[SUCCEEDED] == len(ids)
    assert all(job.attempts == 1 for job in producer.jobs())


def test_handler_that_fails_twice_then_succeeds(queue):
    calls = Counter()

    @queue.handler("flaky")
    def flaky(ctx, payload):
        calls[ctx.job_id] += 1
        if ctx.attempt < 3:
            raise RuntimeError(f"flaky failure on attempt {ctx.attempt}")

    job_id = queue.enqueue("flaky", max_attempts=5)
    Worker(queue, **FAST).run(until_empty=True)

    job = queue.get_job(job_id)
    assert job.status == SUCCEEDED
    assert job.attempts == 3
    assert calls[job_id] == 3
    assert "flaky failure on attempt 2" in job.last_error
    kinds = [kind for _, kind, _ in queue.events(job_id)]
    assert kinds.count("retry") == 2
    assert kinds[-1] == "succeeded"


def test_handler_that_always_fails_ends_failed_with_the_error(queue):
    @queue.handler("broken")
    def broken(ctx, payload):
        raise ValueError(f"boom {payload['n']}")

    job_id = queue.enqueue("broken", {"n": 7}, max_attempts=4)
    Worker(queue, **FAST).run(until_empty=True)

    job = queue.get_job(job_id)
    assert job.status == FAILED
    assert job.attempts == 4
    assert "ValueError: boom 7" in job.last_error
    assert "Traceback" in job.last_error
    assert job.finished_at is not None


def test_retries_wait_for_the_backoff(db_path):
    q = Queue(db_path, backoff_base=0.3, backoff_cap=10, backoff_jitter=0)
    started = []

    @q.handler("slow_retry")
    def slow_retry(ctx, payload):
        started.append(time.monotonic())
        if ctx.attempt < 3:
            raise RuntimeError("again")

    q.enqueue("slow_retry", max_attempts=3)
    Worker(q, **FAST).run(until_empty=True)

    gaps = [b - a for a, b in zip(started, started[1:], strict=False)]
    assert len(gaps) == 2
    assert gaps[0] >= 0.3
    assert gaps[1] >= 0.6


def test_heartbeats_keep_a_long_job_alive(queue):
    @queue.handler("long")
    def long(ctx, payload):
        time.sleep(1.2)

    job_id = queue.enqueue("long", max_attempts=1)
    worker = Worker(
        queue, poll_interval=0.01, heartbeat_interval=0.1, stale_after=0.4, reap_interval=0.05
    )
    thread = start_in_thread(worker, until_empty=True)

    wait_for(lambda: queue.get_job(job_id).status == RUNNING, message="job never started")
    beats = []
    while (job := queue.get_job(job_id)).status == RUNNING:
        beats.append(job.heartbeat_at)
        time.sleep(0.05)
    thread.join(timeout=5)

    assert len(set(beats)) >= 5, "heartbeat_at should move forward while the job runs"
    assert beats == sorted(beats)
    job = queue.get_job(job_id)
    assert job.status == SUCCEEDED, job.last_error
    assert job.attempts == 1
    assert "reaped" not in [kind for _, kind, _ in queue.events(job_id)]


def test_worker_reaper_recovers_a_job_from_a_dead_worker(queue):
    done = []

    @queue.handler("task")
    def task(ctx, payload):
        done.append(ctx.attempt)

    job_id = queue.enqueue("task")
    queue.claim("worker-that-died")  # claimed, then never heard from again

    worker = Worker(
        queue, poll_interval=0.01, heartbeat_interval=0.1, stale_after=0.5, reap_interval=0.1
    )
    worker.run(until_empty=True)

    job = queue.get_job(job_id)
    assert job.status == SUCCEEDED
    assert job.attempts == 2
    assert done == [2]
    assert "heartbeat lost" in job.last_error


def test_stop_lets_the_running_job_finish_and_takes_no_more(queue):
    started = threading.Event()
    finished = []

    @queue.handler("work")
    def work(ctx, payload):
        started.set()
        time.sleep(0.8)
        finished.append(payload)

    first = queue.enqueue("work", 1)
    second = queue.enqueue("work", 2)
    worker = Worker(queue, shutdown_grace=10, **FAST)
    thread = start_in_thread(worker)

    assert started.wait(5)
    worker.stop()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert finished == [1]
    assert queue.get_job(first).status == SUCCEEDED
    second_job = queue.get_job(second)
    assert second_job.status == QUEUED
    assert second_job.attempts == 0


def test_grace_timeout_hands_the_job_back(queue):
    started = threading.Event()
    release = threading.Event()
    returned = []

    @queue.handler("stuck")
    def stuck(ctx, payload):
        started.set()
        release.wait(10)
        returned.append(ctx.stopping)

    job_id = queue.enqueue("stuck", max_attempts=3)
    worker = Worker(queue, shutdown_grace=0.3, **FAST)
    thread = start_in_thread(worker)
    assert started.wait(5)

    t0 = time.monotonic()
    worker.stop()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert time.monotonic() - t0 < 2

    job = queue.get_job(job_id)
    assert job.status == QUEUED
    assert job.attempts == 1
    assert job.last_error == SHUTDOWN_REASON

    # The abandoned handler finishes later. Its lease is gone, so it cannot
    # mark the job succeeded behind the queue's back.
    release.set()
    wait_for(lambda: returned, message="handler never returned")
    time.sleep(0.1)
    assert returned == [True]
    assert queue.get_job(job_id).status == QUEUED


def test_worker_settings_are_checked(queue):
    with pytest.raises(ValueError):
        Worker(queue, heartbeat_interval=5, stale_after=5)
    with pytest.raises(ValueError):
        Worker(queue, concurrency=0)
