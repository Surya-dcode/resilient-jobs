"""Handlers used by the tests, including tests that run workers in subprocesses.

Each handler appends lines to the file named by RESJOBS_TEST_LOG. The append
is a single write on a file opened with O_APPEND, so lines from several
processes do not mix.
"""

import os
import time

from resjobs import Queue

queue = Queue(
    os.environ.get("RESJOBS_TEST_DB", "jobtasks.db"),
    backoff_base=0.05,
    backoff_cap=0.2,
)


def record(line: str) -> None:
    path = os.environ.get("RESJOBS_TEST_LOG")
    if not path:
        return
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, (line + "\n").encode())
    finally:
        os.close(fd)


@queue.handler("quick")
def quick(ctx, payload):
    record(f"run {ctx.job_id} {ctx.attempt} {os.getpid()}")
    time.sleep((payload or {}).get("sleep", 0.01))
    record(f"done {ctx.job_id} {ctx.attempt} {os.getpid()}")


@queue.handler("slow_steps")
def slow_steps(ctx, payload):
    record(f"start {ctx.job_id} {ctx.attempt}")
    for i in range(payload["steps"]):
        key = f"step-{i}"
        if ctx.already_done(key):
            record(f"skip {key} {ctx.attempt}")
            continue
        time.sleep(payload["delay"])
        if ctx.save_result(key, {"step": i, "attempt": ctx.attempt}):
            record(f"saved {key} {ctx.attempt}")
