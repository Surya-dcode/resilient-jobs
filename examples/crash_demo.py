"""Kill a worker with SIGKILL in the middle of a job and watch another one finish it.

    python examples/crash_demo.py

What it does:
  1. Creates a fresh SQLite file in a temporary folder and enqueues one
     build_report job (see slow_task.py).
  2. Starts a worker process and waits until it has saved three sections.
  3. Kills that worker with SIGKILL, so it gets no chance to clean up.
  4. Starts a second worker. Its reaper notices the job's heartbeat has gone
     stale, puts the job back in the queue, and the worker finishes it,
     skipping the sections that were already saved.
  5. Prints the job's results and history.
"""

import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from resjobs import Queue

HERE = Path(__file__).resolve().parent
HEARTBEAT = "0.5"
STALE_AFTER = "2"


def start_worker(db: Path, *extra: str) -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "resjobs", "worker",
        "--db", str(db),
        "--module", "slow_task",
        "--heartbeat-interval", HEARTBEAT,
        "--stale-after", STALE_AFTER,
        "--poll-interval", "0.2",
        *extra,
    ]  # fmt: skip
    return subprocess.Popen(cmd, cwd=HERE)


def banner(text: str) -> None:
    print(f"\n=== {text} ===", flush=True)


def main() -> None:
    if os.name != "posix":
        sys.exit("this demo uses SIGKILL, so it needs Linux or macOS")

    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "demo.db"
        queue = Queue(db)
        job_id = queue.enqueue(
            "build_report", {"sections": 6, "seconds_per_section": 0.7}, max_attempts=3
        )
        banner(f"enqueued job {job_id}, starting worker A")

        worker_a = start_worker(db)
        while len(queue.results(job_id)) < 3:
            time.sleep(0.1)

        banner(f"killing worker A (pid {worker_a.pid}) with SIGKILL")
        worker_a.send_signal(signal.SIGKILL)
        worker_a.wait()
        job = queue.get_job(job_id)
        print(f"job {job_id} is still marked {job.status!r} by a worker that no longer exists")
        print(f"saved so far: {sorted(queue.results(job_id))}")

        banner(f"starting worker B (it reaps jobs with no heartbeat for {STALE_AFTER}s)")
        worker_b = start_worker(db, "--until-empty")
        worker_b.wait()

        job = queue.get_job(job_id)
        banner(f"job {job_id}: {job.status}, attempts = {job.attempts}")
        for key, value in queue.results(job_id).items():
            print(f"  {key}: {value}")
        print("history:")
        for at, kind, detail in queue.events(job_id):
            stamp = time.strftime("%H:%M:%S", time.localtime(at))
            print(f"  {stamp}  {kind:<9} {detail or ''}".rstrip())


if __name__ == "__main__":
    main()
