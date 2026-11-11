"""The job table and every state change a job can go through.

All state lives in one SQLite file. Each thread (and each process) gets its own
connection. Every change that has to be atomic runs inside ``BEGIN IMMEDIATE``,
which takes SQLite's single write lock up front, so two writers can never
interleave inside one change.

A claimed job is identified by its *lease*: the job id, the worker id that owns
it, and the attempt number. Every write a worker makes about a running job
(heartbeat, result, success, failure) checks all three. If the reaper has
already taken the job away, the check fails and the write is dropped, so a
worker that was only slow, not dead, cannot overwrite the state of a newer
attempt.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from .backoff import backoff_delay

log = logging.getLogger("resjobs")

QUEUED = "queued"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
STATUSES = (QUEUED, RUNNING, SUCCEEDED, FAILED)

MAX_ERROR_CHARS = 4000

Handler = Callable[[Any, Any], Any]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL,
    payload       TEXT    NOT NULL,
    status        TEXT    NOT NULL
                  CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_attempts  INTEGER NOT NULL CHECK (max_attempts >= 1),
    run_after     REAL    NOT NULL,
    lease_owner   TEXT,
    started_at    REAL,
    heartbeat_at  REAL,
    finished_at   REAL,
    last_error    TEXT,
    created_at    REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_ready   ON jobs (status, run_after, id);
CREATE INDEX IF NOT EXISTS jobs_running ON jobs (status, heartbeat_at);

CREATE TABLE IF NOT EXISTS results (
    job_id      INTEGER NOT NULL REFERENCES jobs (id),
    key         TEXT    NOT NULL,
    value       TEXT    NOT NULL,
    attempt     INTEGER NOT NULL,
    created_at  REAL    NOT NULL,
    UNIQUE (job_id, key)
);

CREATE TABLE IF NOT EXISTS events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id  INTEGER NOT NULL REFERENCES jobs (id),
    at      REAL    NOT NULL,
    kind    TEXT    NOT NULL,
    detail  TEXT
);
CREATE INDEX IF NOT EXISTS events_job ON events (job_id, id);
"""

_JOB_COLUMNS = (
    "id, name, payload, status, attempts, max_attempts, run_after, lease_owner, "
    "started_at, heartbeat_at, finished_at, last_error, created_at"
)

# The WHERE clause that proves the caller still holds the lease on a job.
_LEASE_HELD = "id = ? AND status = 'running' AND lease_owner = ? AND attempts = ?"


class LeaseLost(RuntimeError):
    """The worker no longer owns this job, usually because the reaper took it."""


@dataclass(frozen=True)
class Job:
    id: int
    name: str
    payload: Any
    status: str
    attempts: int
    max_attempts: int
    run_after: float
    lease_owner: str | None
    started_at: float | None
    heartbeat_at: float | None
    finished_at: float | None
    last_error: str | None
    created_at: float

    @classmethod
    def from_row(cls, row: sqlite3.Row | tuple) -> Job:
        values = list(row)
        values[2] = json.loads(values[2])
        return cls(*values)

    @property
    def lease(self) -> tuple[int, str | None, int]:
        return (self.id, self.lease_owner, self.attempts)


@dataclass(frozen=True)
class ReapedJob:
    job_id: int
    action: str  # "requeued" or "failed"
    reason: str


class Queue:
    """A job queue stored in one SQLite file.

    The file is created on first use, not when the object is built, so a module
    can create a ``Queue`` at import time without touching the disk.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        backoff_base: float = 1.0,
        backoff_cap: float = 300.0,
        backoff_jitter: float = 0.5,
        busy_timeout: float = 10.0,
    ) -> None:
        self.path = os.fspath(path)
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.backoff_jitter = backoff_jitter
        self.busy_timeout = busy_timeout
        self.handlers: dict[str, Handler] = {}
        self._local = threading.local()

    def __repr__(self) -> str:
        return f"Queue({self.path!r})"

    # Handlers ---------------------------------------------------------------

    def handler(self, name: str) -> Callable[[Handler], Handler]:
        """Decorator that registers ``fn(ctx, payload)`` for jobs called ``name``."""

        def register(fn: Handler) -> Handler:
            self.register(name, fn)
            return fn

        return register

    def register(self, name: str, fn: Handler) -> None:
        if name in self.handlers and self.handlers[name] is not fn:
            raise ValueError(f"a handler for {name!r} is already registered")
        self.handlers[name] = fn

    def with_path(self, path: str | os.PathLike[str]) -> Queue:
        """Return a queue on another file with the same handlers and settings."""
        other = Queue(
            path,
            backoff_base=self.backoff_base,
            backoff_cap=self.backoff_cap,
            backoff_jitter=self.backoff_jitter,
            busy_timeout=self.busy_timeout,
        )
        other.handlers.update(self.handlers)
        return other

    # Connections ------------------------------------------------------------

    def _conn(self) -> sqlite3.Connection:
        # One connection per thread. The pid check matters after os.fork():
        # a child must never reuse the parent's connection.
        conn = getattr(self._local, "conn", None)
        if conn is not None and self._local.pid == os.getpid():
            return conn
        conn = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout,
            isolation_level=None,  # autocommit; transactions are explicit
            check_same_thread=True,
        )
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout * 1000)}")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = FULL")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN IMMEDIATE")
        try:
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    conn.execute(statement)
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        self._local.conn = conn
        self._local.pid = os.getpid()
        return conn

    def close(self) -> None:
        """Close this thread's connection, if it has one."""
        conn = getattr(self._local, "conn", None)
        if conn is not None and self._local.pid == os.getpid():
            conn.close()
        self._local.conn = None

    def _query(self, sql: str, args: tuple = ()) -> list[tuple]:
        return self._conn().execute(sql, args).fetchall()

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        conn = self._conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")

    @staticmethod
    def _event(
        conn: sqlite3.Connection, job_id: int, kind: str, now: float, detail: str | None = None
    ) -> None:
        conn.execute(
            "INSERT INTO events (job_id, at, kind, detail) VALUES (?, ?, ?, ?)",
            (job_id, now, kind, detail),
        )

    # Producing --------------------------------------------------------------

    def enqueue(
        self,
        name: str,
        payload: Any = None,
        *,
        max_attempts: int = 3,
        delay: float = 0.0,
    ) -> int:
        """Add a job and return its id."""
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        body = json.dumps(payload)
        now = time.time()
        with self._write() as conn:
            cur = conn.execute(
                "INSERT INTO jobs (name, payload, status, max_attempts, run_after, created_at) "
                "VALUES (?, ?, 'queued', ?, ?, ?)",
                (name, body, max_attempts, now + max(0.0, delay), now),
            )
            job_id = int(cur.lastrowid)
            self._event(conn, job_id, "enqueued", now)
        return job_id

    # Worker side ------------------------------------------------------------

    def claim(
        self, owner: str, names: list[str] | None = None, now: float | None = None
    ) -> Job | None:
        """Take the oldest ready job, or return None if there is none.

        The select and the update are one statement inside one write
        transaction, and the update repeats ``status = 'queued'``. Two workers
        calling this at the same moment can never both get the same job.

        The attempt counter goes up here, at the start of an attempt, so an
        attempt that dies with its process is already counted when the reaper
        looks at the job.
        """
        now = time.time() if now is None else now
        names = list(self.handlers) if names is None else names
        if not names:
            return None
        marks = ", ".join("?" for _ in names)
        with self._write() as conn:
            row = conn.execute(
                f"""
                UPDATE jobs
                   SET status = 'running',
                       attempts = attempts + 1,
                       lease_owner = ?,
                       started_at = ?,
                       heartbeat_at = ?
                 WHERE id = (
                        SELECT id FROM jobs
                         WHERE status = 'queued' AND run_after <= ? AND name IN ({marks})
                         ORDER BY run_after, id
                         LIMIT 1)
                   AND status = 'queued'
                RETURNING {_JOB_COLUMNS}
                """,
                (owner, now, now, now, *names),
            ).fetchone()
            if row is None:
                return None
            job = Job.from_row(row)
            self._event(conn, job.id, "claimed", now, f"attempt {job.attempts} by {owner}")
        return job

    def heartbeat(self, job: Job, now: float | None = None) -> bool:
        """Record that the worker holding ``job`` is alive. False if the lease is gone."""
        now = time.time() if now is None else now
        with self._write() as conn:
            cur = conn.execute(
                f"UPDATE jobs SET heartbeat_at = ? WHERE {_LEASE_HELD}", (now, *job.lease)
            )
        return cur.rowcount == 1

    def complete(self, job: Job) -> bool:
        """Mark a job succeeded. False if the lease was lost first."""
        now = time.time()
        with self._write() as conn:
            cur = conn.execute(
                f"UPDATE jobs SET status = 'succeeded', finished_at = ? WHERE {_LEASE_HELD}",
                (now, *job.lease),
            )
            if cur.rowcount == 1:
                self._event(conn, job.id, "succeeded", now, f"attempt {job.attempts}")
        return cur.rowcount == 1

    def fail(self, job: Job, error: str) -> str | None:
        """Record a failed attempt.

        Requeues the job with a backoff delay, or marks it failed if this was
        the last allowed attempt. Returns the new status, or None if the lease
        was lost first.
        """
        now = time.time()
        error = error[-MAX_ERROR_CHARS:]
        with self._write() as conn:
            if job.attempts >= job.max_attempts:
                cur = conn.execute(
                    f"UPDATE jobs SET status = 'failed', finished_at = ?, last_error = ? "
                    f"WHERE {_LEASE_HELD}",
                    (now, error, *job.lease),
                )
                status, detail = FAILED, f"attempt {job.attempts} failed, no attempts left"
            else:
                delay = self.retry_delay(job.attempts)
                cur = conn.execute(
                    f"UPDATE jobs SET status = 'queued', run_after = ?, last_error = ?, "
                    f"lease_owner = NULL WHERE {_LEASE_HELD}",
                    (now + delay, error, *job.lease),
                )
                status, detail = QUEUED, f"attempt {job.attempts} failed, retry in {delay:.2f}s"
            if cur.rowcount != 1:
                return None
            self._event(conn, job.id, "retry" if status == QUEUED else "failed", now, detail)
        return status

    def release(self, job: Job, reason: str) -> bool:
        """Put a running job straight back in the queue (used on shutdown)."""
        now = time.time()
        with self._write() as conn:
            cur = conn.execute(
                f"UPDATE jobs SET status = 'queued', run_after = ?, last_error = ?, "
                f"lease_owner = NULL WHERE {_LEASE_HELD}",
                (now, reason, *job.lease),
            )
            if cur.rowcount == 1:
                self._event(conn, job.id, "released", now, reason)
        return cur.rowcount == 1

    def retry_delay(self, attempt: int) -> float:
        return backoff_delay(
            attempt, base=self.backoff_base, cap=self.backoff_cap, jitter=self.backoff_jitter
        )

    # Recovery ---------------------------------------------------------------

    def reap(self, stale_after: float, now: float | None = None) -> list[ReapedJob]:
        """Recover running jobs whose worker stopped sending heartbeats.

        A job is stale when its last heartbeat is more than ``stale_after``
        seconds old. It goes back to the queue with a backoff delay, or to
        ``failed`` if it has used all its attempts. Safe to call from any
        number of workers at once: the whole pass is one write transaction.
        """
        if stale_after <= 0:
            raise ValueError("stale_after must be positive")
        now = time.time() if now is None else now
        reaped: list[ReapedJob] = []
        with self._write() as conn:
            rows = conn.execute(
                "SELECT id, lease_owner, attempts, max_attempts, heartbeat_at FROM jobs "
                "WHERE status = 'running' AND heartbeat_at < ? ORDER BY id",
                (now - stale_after,),
            ).fetchall()
            for job_id, owner, attempts, max_attempts, heartbeat_at in rows:
                age = now - heartbeat_at
                reason = (
                    f"heartbeat lost: worker {owner} last seen {age:.1f}s ago "
                    f"(stale_after={stale_after:g}s) during attempt {attempts}"
                )
                if attempts >= max_attempts:
                    reason += ", no attempts left"
                    conn.execute(
                        "UPDATE jobs SET status = 'failed', finished_at = ?, last_error = ? "
                        "WHERE id = ? AND status = 'running'",
                        (now, reason, job_id),
                    )
                    action = FAILED
                else:
                    delay = self.retry_delay(attempts)
                    conn.execute(
                        "UPDATE jobs SET status = 'queued', run_after = ?, last_error = ?, "
                        "lease_owner = NULL WHERE id = ? AND status = 'running'",
                        (now + delay, reason, job_id),
                    )
                    action = "requeued"
                self._event(conn, job_id, "reaped", now, f"{action}: {reason}")
                reaped.append(ReapedJob(job_id, action, reason))
        for item in reaped:
            log.warning("reaped job %s (%s): %s", item.job_id, item.action, item.reason)
        return reaped

    # Results ----------------------------------------------------------------

    def save_result(self, job: Job, key: str, value: Any) -> bool:
        """Store one named result for a job, at most once.

        Returns True if this call wrote the row and False if the key was
        already there (for example from an attempt that crashed after saving
        it). Raises ``LeaseLost`` if the worker no longer owns the job.
        """
        body = json.dumps(value)
        now = time.time()
        with self._write() as conn:
            held = conn.execute(f"SELECT 1 FROM jobs WHERE {_LEASE_HELD}", job.lease).fetchone()
            if held is None:
                raise LeaseLost(f"job {job.id} attempt {job.attempts} no longer owns its lease")
            cur = conn.execute(
                "INSERT INTO results (job_id, key, value, attempt, created_at) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT (job_id, key) DO NOTHING",
                (job.id, key, body, job.attempts, now),
            )
        return cur.rowcount == 1

    def has_result(self, job_id: int, key: str) -> bool:
        return bool(
            self._query("SELECT 1 FROM results WHERE job_id = ? AND key = ?", (job_id, key))
        )

    def get_result(self, job_id: int, key: str, default: Any = None) -> Any:
        rows = self._query("SELECT value FROM results WHERE job_id = ? AND key = ?", (job_id, key))
        return json.loads(rows[0][0]) if rows else default

    def results(self, job_id: int) -> dict[str, Any]:
        rows = self._query(
            "SELECT key, value FROM results WHERE job_id = ? ORDER BY rowid", (job_id,)
        )
        return {key: json.loads(value) for key, value in rows}

    # Inspection -------------------------------------------------------------

    def get_job(self, job_id: int) -> Job | None:
        rows = self._query(f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id = ?", (job_id,))
        return Job.from_row(rows[0]) if rows else None

    def jobs(self, status: str | None = None) -> list[Job]:
        sql = f"SELECT {_JOB_COLUMNS} FROM jobs"
        args: tuple = ()
        if status is not None:
            sql += " WHERE status = ?"
            args = (status,)
        rows = self._query(sql + " ORDER BY id", args)
        return [Job.from_row(row) for row in rows]

    def counts(self) -> dict[str, int]:
        counts = dict.fromkeys(STATUSES, 0)
        for status, n in self._query("SELECT status, COUNT(*) FROM jobs GROUP BY status"):
            counts[status] = n
        return counts

    def unfinished(self) -> int:
        """Number of jobs that are queued or running."""
        rows = self._query("SELECT COUNT(*) FROM jobs WHERE status IN ('queued', 'running')")
        return int(rows[0][0])

    def events(self, job_id: int) -> list[tuple[float, str, str | None]]:
        sql = "SELECT at, kind, detail FROM events WHERE job_id = ? ORDER BY id"
        return [tuple(row) for row in self._query(sql, (job_id,))]
