"""The object a handler receives as its first argument."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .queue import Job, Queue


class JobContext:
    """What a handler can see and do while its job runs.

    A job can run more than once (after a crash, or after a failure that gets
    retried), so a handler should treat every side effect as something that
    may already have happened. ``save_result`` and ``already_done`` are the
    tools for that.
    """

    def __init__(self, queue: Queue, job: Job, worker_id: str, stopping: threading.Event):
        self._queue = queue
        self._job = job
        self._stopping = stopping
        self._lease_lost = threading.Event()
        self.worker_id = worker_id

    @property
    def job(self) -> Job:
        return self._job

    @property
    def job_id(self) -> int:
        return self._job.id

    @property
    def name(self) -> str:
        return self._job.name

    @property
    def attempt(self) -> int:
        """The current attempt number, starting at 1."""
        return self._job.attempts

    @property
    def max_attempts(self) -> int:
        return self._job.max_attempts

    @property
    def stopping(self) -> bool:
        """True once the worker has been asked to shut down."""
        return self._stopping.is_set()

    @property
    def lease_lost(self) -> bool:
        """True if a heartbeat found that this worker no longer owns the job."""
        return self._lease_lost.is_set()

    def _mark_lease_lost(self) -> None:
        self._lease_lost.set()

    def save_result(self, key: str, value: Any) -> bool:
        """Store a JSON-serialisable result under ``key``, once per job.

        Returns False if the key was already saved, for example by an earlier
        attempt that crashed afterwards. The first value saved is kept.
        """
        return self._queue.save_result(self._job, key, value)

    def already_done(self, key: str) -> bool:
        """True if a result for ``key`` exists, so the step can be skipped."""
        return self._queue.has_result(self._job.id, key)

    def get_result(self, key: str, default: Any = None) -> Any:
        return self._queue.get_result(self._job.id, key, default)

    def results(self) -> dict[str, Any]:
        return self._queue.results(self._job.id)

    def heartbeat(self) -> bool:
        """Send a heartbeat now, on top of the automatic ones."""
        alive = self._queue.heartbeat(self._job)
        if not alive:
            self._mark_lease_lost()
        return alive
