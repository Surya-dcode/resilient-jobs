"""The worker: claims jobs, runs handlers, sends heartbeats, reaps stale jobs."""

from __future__ import annotations

import logging
import os
import signal
import socket
import sqlite3
import threading
import time
import traceback
import uuid

from .context import JobContext
from .queue import Job, Queue

log = logging.getLogger("resjobs")

SHUTDOWN_REASON = "worker shut down before the job finished"


class Worker:
    """Runs jobs from a queue until told to stop.

    ``concurrency`` jobs run at once, each in its own thread. One more thread
    runs the reaper every ``reap_interval`` seconds, so any worker that is up
    will recover jobs left behind by a worker that died.

    ``stale_after`` should be a few times ``heartbeat_interval``: a job is only
    treated as abandoned when that many seconds pass without a heartbeat. All
    workers on the same file should use the same values.
    """

    def __init__(
        self,
        queue: Queue,
        concurrency: int = 1,
        *,
        worker_id: str | None = None,
        poll_interval: float = 0.5,
        heartbeat_interval: float = 5.0,
        stale_after: float = 30.0,
        reap_interval: float | None = None,
        shutdown_grace: float = 30.0,
        handle_signals: bool = True,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        if stale_after <= heartbeat_interval:
            raise ValueError("stale_after must be longer than heartbeat_interval")
        self.queue = queue
        self.concurrency = concurrency
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.poll_interval = poll_interval
        self.heartbeat_interval = heartbeat_interval
        self.stale_after = stale_after
        self.reap_interval = reap_interval if reap_interval is not None else stale_after / 2
        self.shutdown_grace = shutdown_grace
        self.handle_signals = handle_signals

        self._stopping = threading.Event()
        self._force = threading.Event()
        self._until_empty = False
        self._active: dict[int, Job] = {}
        self._active_lock = threading.Lock()

    # Public -----------------------------------------------------------------

    def stop(self) -> None:
        """Ask the worker to stop taking jobs. Running jobs get the grace period."""
        self._stopping.set()

    @property
    def stopping(self) -> bool:
        return self._stopping.is_set()

    def active_jobs(self) -> list[int]:
        with self._active_lock:
            return sorted(self._active)

    def run(self, until_empty: bool = False) -> None:
        """Block and process jobs.

        Returns after ``stop()`` is called or SIGTERM/SIGINT arrives (and the
        running jobs finish or the grace period ends). With ``until_empty`` it
        also returns once no job is queued or running.
        """
        self._stopping.clear()
        self._force.clear()
        self._until_empty = until_empty

        previous = self._install_signal_handlers()
        log.info(
            "worker %s started: %d slot(s), handlers %s",
            self.worker_id,
            self.concurrency,
            sorted(self.queue.handlers),
        )
        reaper = threading.Thread(target=self._reaper_loop, name="resjobs-reaper", daemon=True)
        slots = [
            threading.Thread(
                target=self._slot_loop, args=(i,), name=f"resjobs-slot-{i}", daemon=True
            )
            for i in range(self.concurrency)
        ]
        try:
            reaper.start()
            for thread in slots:
                thread.start()
            while not self._stopping.is_set() and any(t.is_alive() for t in slots):
                self._stopping.wait(0.1)
            self._stopping.set()
            self._wait_for_slots(slots)
        finally:
            self._stopping.set()
            self._release_unfinished()
            reaper.join(timeout=5)
            self._restore_signal_handlers(previous)
            self.queue.close()
            log.info("worker %s stopped", self.worker_id)

    # Shutdown ---------------------------------------------------------------

    def _install_signal_handlers(self) -> dict[int, object]:
        if not self.handle_signals or threading.current_thread() is not threading.main_thread():
            return {}
        previous = {}
        for signum in (signal.SIGTERM, signal.SIGINT):
            previous[signum] = signal.signal(signum, self._on_signal)
        return previous

    @staticmethod
    def _restore_signal_handlers(previous: dict[int, object]) -> None:
        for signum, handler in previous.items():
            signal.signal(signum, handler)

    def _on_signal(self, signum: int, frame: object) -> None:
        name = signal.Signals(signum).name
        if self._stopping.is_set():
            log.warning("%s again: not waiting for running jobs", name)
            self._force.set()
        else:
            log.info("%s received: finishing running jobs, taking no new ones", name)
            self._stopping.set()

    def _wait_for_slots(self, slots: list[threading.Thread]) -> None:
        deadline = time.monotonic() + self.shutdown_grace
        for thread in slots:
            while thread.is_alive() and not self._force.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                thread.join(min(0.1, remaining))

    def _release_unfinished(self) -> None:
        # Jobs still running here hit the grace timeout (or a second signal).
        # Hand them back now instead of making another worker wait for the
        # heartbeat to go stale. If the handler thread finishes later anyway,
        # its writes are refused because the lease no longer matches.
        with self._active_lock:
            leftover = list(self._active.values())
        for job in leftover:
            try:
                if self.queue.release(job, SHUTDOWN_REASON):
                    log.warning("job %s released: %s", job.id, SHUTDOWN_REASON)
            except sqlite3.Error:
                log.exception("could not release job %s; the reaper will recover it", job.id)

    # Threads ----------------------------------------------------------------

    def _slot_loop(self, index: int) -> None:
        owner = f"{self.worker_id}/{index}"
        try:
            while not self._stopping.is_set():
                try:
                    job = self.queue.claim(owner)
                except sqlite3.OperationalError:
                    log.exception("claim failed, will try again")
                    self._stopping.wait(self.poll_interval)
                    continue
                if job is None:
                    if self._until_empty and self.queue.unfinished() == 0:
                        return
                    self._stopping.wait(self.poll_interval)
                    continue
                self._run_job(owner, job)
        finally:
            self.queue.close()

    def _run_job(self, owner: str, job: Job) -> None:
        ctx = JobContext(self.queue, job, owner, self._stopping)
        with self._active_lock:
            self._active[job.id] = job
        beat_stop = threading.Event()
        beat = threading.Thread(
            target=self._heartbeat_loop,
            args=(job, ctx, beat_stop),
            name=f"resjobs-heartbeat-{job.id}",
            daemon=True,
        )
        beat.start()
        log.info(
            "job %s (%s) attempt %d/%d started", job.id, job.name, job.attempts, job.max_attempts
        )
        try:
            handler = self.queue.handlers[job.name]
            try:
                handler(ctx, job.payload)
            except Exception as exc:
                outcome = self.queue.fail(job, traceback.format_exc())
                if outcome is None:
                    log.warning("job %s raised %r after losing its lease", job.id, exc)
                else:
                    log.warning(
                        "job %s attempt %d failed (%r), now %s", job.id, job.attempts, exc, outcome
                    )
            else:
                if self.queue.complete(job):
                    log.info("job %s succeeded", job.id)
                else:
                    log.warning(
                        "job %s finished after losing its lease; result not recorded", job.id
                    )
        finally:
            beat_stop.set()
            beat.join()
            with self._active_lock:
                self._active.pop(job.id, None)

    def _heartbeat_loop(self, job: Job, ctx: JobContext, stop: threading.Event) -> None:
        try:
            while not stop.wait(self.heartbeat_interval):
                try:
                    if not self.queue.heartbeat(job):
                        ctx._mark_lease_lost()
                        log.warning("job %s: lease lost, stopping heartbeats", job.id)
                        return
                except sqlite3.Error:
                    log.exception("heartbeat for job %s failed, will try again", job.id)
        finally:
            self.queue.close()

    def _reaper_loop(self) -> None:
        try:
            while True:
                try:
                    self.queue.reap(self.stale_after)
                except sqlite3.Error:
                    log.exception("reaper pass failed, will try again")
                if self._stopping.wait(self.reap_interval):
                    return
        finally:
            self.queue.close()
