# resilient-jobs

Background jobs get cut off midway by crashes, restarts and out-of-memory kills, and a simple queue then either loses track of the job or runs it again from scratch. resilient-jobs is a small background job queue and worker for Python, stored in a single SQLite file. A job that is running when its worker crashes, is killed, or is restarted gets picked up again by another worker, and the results it already saved are not written a second time. It has no runtime dependencies outside the standard library.

## The problem

Work that takes more than a few seconds usually runs in the background: resizing images, calling a slow API, building a report. The trouble starts when the thing running that work goes away in the middle. A user closes the browser tab that was waiting on the job, a container is rescheduled onto another node, a deploy restarts the process, or the kernel kills it for using too much memory.

When that happens, a naive queue is left in one of two bad states. Either the job is marked "running" forever because nobody is left to mark it done, or it gets run again from the start and repeats work it already did, such as charging a card twice or writing the same row twice.

This project shows one way to handle that with a few well-understood pieces: an atomic claim, a heartbeat, a reaper that recovers jobs whose heartbeat stopped, retries with backoff, and results that can only be written once.

## How a job moves

```
                            enqueue()
                                |
                                v
                         +-------------+
           +------------>|   queued    |
           |             +-------------+
           |                    |
           |                    | claim (one transaction):
           |                    | lease owner recorded, attempts + 1
           |                    v
           |             +-------------+
           |             |   running   |  heartbeat_at updated every
           |             +-------------+  heartbeat_interval seconds
           |               |    |    |
           +---------------+    |    +----------------------+
    attempts left, and one of:  |                           |
    - retry: handler raised     | handler                   | no attempts left, and
    - reap: no heartbeat for    | returned                  | handler raised or
      stale_after seconds       |                           | no heartbeat for
    - release: worker shut      |                           | stale_after seconds
      down mid-job              v                           v
                         +-------------+             +-------------+
                         |  succeeded  |             |   failed    |
                         +-------------+             +-------------+
```

## Quick start

You need Python 3.11 or newer on Linux or macOS.

```bash
pip install -e .
```

Define a queue and its handlers in a module, for example `myapp/tasks.py`:

```python
from resjobs import Queue

q = Queue("jobs.db")


@q.handler("resize")
def resize(ctx, payload):
    for size in (64, 256, 1024):
        key = f"thumb-{size}"
        if ctx.already_done(key):
            continue  # finished by an earlier attempt
        path = make_thumbnail(payload["path"], size)
        ctx.save_result(key, path)  # stored once per job, never twice
```

Add jobs from anywhere that can open the same file:

```python
from myapp.tasks import q

q.enqueue("resize", {"path": "a.png"}, max_attempts=5)
```

Run a worker, either from Python:

```python
from resjobs import Worker
from myapp.tasks import q

Worker(q, concurrency=2).run()
```

or from the command line:

```bash
resjobs enqueue resize --db jobs.db --payload '{"path": "a.png"}' --max-attempts 5
resjobs worker --db jobs.db --module myapp.tasks --concurrency 2
resjobs status --db jobs.db     # counts by status
resjobs show 1 --db jobs.db     # one job: fields, saved results, history
resjobs reap --db jobs.db --stale-after 30
```

`--module` takes `package.module` (which must contain exactly one `Queue`) or `package.module:name`. The current directory is added to the import path. `--db` defaults to `$RESJOBS_DB`, then `jobs.db`. For `worker`, leaving out `--db` uses the path the module's `Queue` was created with.

### What a handler gets

A handler is called as `handler(ctx, payload)`, where `payload` is the decoded JSON from `enqueue` and `ctx` is a `JobContext`:

| Name | What it does |
|---|---|
| `ctx.job_id`, `ctx.name`, `ctx.attempt`, `ctx.max_attempts` | Facts about this run. `attempt` starts at 1. |
| `ctx.save_result(key, value)` | Stores a JSON value under `key` for this job. Returns `False` if that key was already saved. |
| `ctx.already_done(key)` | `True` if `key` has a saved result, so the step can be skipped. |
| `ctx.get_result(key)`, `ctx.results()` | Read saved results back. |
| `ctx.stopping` | `True` once the worker has been asked to shut down. Long handlers can check it. |
| `ctx.lease_lost` | `True` if a heartbeat found that this worker no longer owns the job. |

Returning normally marks the job succeeded. Raising any exception counts as a failed attempt.

## Guarantees and how each one works

The code is in `src/resjobs/queue.py` (all database state changes) and `src/resjobs/worker.py` (threads, timers, signals).

### 1. Atomic claim

Two workers never run the same job at the same time.

`Queue.claim` runs a single statement inside `BEGIN IMMEDIATE`:

```sql
UPDATE jobs
   SET status = 'running', attempts = attempts + 1,
       lease_owner = ?, started_at = ?, heartbeat_at = ?
 WHERE id = (SELECT id FROM jobs
              WHERE status = 'queued' AND run_after <= ? AND name IN (...)
              ORDER BY run_after, id LIMIT 1)
   AND status = 'queued'
RETURNING ...
```

`BEGIN IMMEDIATE` takes SQLite's write lock before reading, so the select and the update cannot be split by another writer, and the repeated `status = 'queued'` check means a job that is no longer queued is never returned. The worker id and start time are recorded on the row. A worker only claims jobs whose names it has handlers for.

The lease is the triple (job id, worker id, attempt number). Every later write about a running job (heartbeat, result, success, failure) includes all three in its `WHERE` clause. If the reaper has given the job to someone else in the meantime, the write matches no row and is dropped, so a worker that was slow rather than dead cannot overwrite a newer attempt.

Tests: `test_concurrent_claims_never_hand_out_a_job_twice`, `test_threaded_workers_run_each_job_exactly_once`, `test_worker_processes_run_each_job_exactly_once`, `test_complete_and_fail_are_fenced_by_the_lease`.

### 2. Heartbeats

While a handler runs, a separate thread updates `heartbeat_at` every `heartbeat_interval` seconds (default 5). If a heartbeat update matches no row, the worker has lost the lease: heartbeats stop and `ctx.lease_lost` becomes true.

Test: `test_heartbeats_keep_a_long_job_alive`.

### 3. Stale-job recovery

`Queue.reap(stale_after)` finds `running` jobs whose `heartbeat_at` is more than `stale_after` seconds old (default 30). In one transaction it either puts each one back in the queue with a backoff `run_after`, or marks it `failed` if it has used all its attempts. The reason is stored in `last_error` and in the job's history, for example:

```
heartbeat lost: worker host:85489:a99ada/0 last seen 2.2s ago (stale_after=2s) during attempt 1
```

Every worker runs the reaper once at startup and then on a timer (every `stale_after / 2` seconds by default), so as long as any worker is up, abandoned jobs come back. You can also run the reaper by hand with `resjobs reap`.

The attempt counter goes up when a job is claimed, not when it ends. An attempt that dies along with its process is therefore already counted when the reaper sees it, and a job that crashes its worker every time still stops after `max_attempts`.

`stale_after` must be longer than `heartbeat_interval` (the worker refuses otherwise). A few times longer is a good choice, so that one slow heartbeat does not get a healthy job reaped. All workers sharing a file should use the same values.

Tests: `test_reap_requeues_stale_jobs_and_says_why`, `test_reap_fails_a_job_that_has_no_attempts_left`, `test_worker_reaper_recovers_a_job_from_a_dead_worker`, `test_job_survives_kill_9_and_resumes_without_duplicate_results`.

### 4. Retries with backoff

If a handler raises, the worker stores the traceback in `last_error` and either requeues the job or marks it `failed` when `attempts` has reached `max_attempts`. The delay before the next try comes from `backoff_delay` in `src/resjobs/backoff.py`:

```
d = min(cap, base * 2 ** (attempt - 1))
delay = d * (1 - jitter) + random.uniform(0, d * jitter)
```

With the default `jitter=0.5`, attempt `n` waits between `d / 2` and `d`. The range for the next attempt starts where this one ends, so delays never get shorter from one attempt to the next until the cap, and jobs that failed at the same moment do not all retry at the same moment. `base`, `cap` and `jitter` are set on the `Queue` (`backoff_base`, `backoff_cap`, `backoff_jitter`).

Tests: `test_handler_that_fails_twice_then_succeeds`, `test_handler_that_always_fails_ends_failed_with_the_error`, `test_retries_wait_for_the_backoff`, and the tests in `tests/test_backoff.py`.

### 5. Idempotent results

`ctx.save_result(key, value)` writes to a `results` table with `UNIQUE (job_id, key)`, using `INSERT ... ON CONFLICT (job_id, key) DO NOTHING`. It returns `True` only for the call that actually wrote the row. If a job re-run after a crash calls `save_result` for a key that is already there, nothing changes and the first value stays. `ctx.already_done(key)` lets the handler skip the work for that step entirely.

Before inserting, `save_result` checks in the same transaction that the caller still holds the lease, and raises `LeaseLost` if it does not.

Execution is at least once, and results stored through `save_result` are exactly once per key. A step that was in progress when the worker died will run again. Side effects outside the database (an email, a payment) need their own idempotency key, and the job id plus the step name makes a good one.

Tests: `test_save_result_writes_each_key_once`, `test_results_survive_into_the_next_attempt`, and the crash test.

### 6. Clean shutdown

On SIGTERM or SIGINT the worker stops claiming new jobs, waits for running handlers to return, and exits. If they are still running after `shutdown_grace` seconds (default 30, `--grace` on the CLI), or a second signal arrives, the worker puts those jobs back in the queue with the reason "worker shut down before the job finished" and exits without waiting further. Should such a handler finish later anyway, its writes are refused because its lease is gone. `Worker.stop()` does the same thing from code.

Tests: `test_stop_lets_the_running_job_finish_and_takes_no_more`, `test_grace_timeout_hands_the_job_back`, `test_sigterm_finishes_the_current_job_then_exits`.

## Try the crash demo

The quickest way to see recovery in action is the script that runs every step for you:

```bash
python examples/crash_demo.py
```

It enqueues one job that writes six "sections", starts a worker, kills it with SIGKILL after three sections, then starts a second worker. The end of the output looks like this (log timestamps removed, worker ids shortened):

```
=== starting worker B (it reaps jobs with no heartbeat for 2s) ===
WARNING resjobs-reaper reaped job 1 (requeued): heartbeat lost: worker host:85489:a99ada/0 last seen 2.2s ago (stale_after=2s) during attempt 1
INFO resjobs-slot-0 job 1 (build_report) attempt 2/3 started
[job 1 attempt 2] section-1 was saved by an earlier attempt, skipping
[job 1 attempt 2] section-2 was saved by an earlier attempt, skipping
[job 1 attempt 2] section-3 was saved by an earlier attempt, skipping
[job 1 attempt 2] writing section-4...
...
=== job 1: succeeded, attempts = 2 ===
  section-1: {'section': 1, 'written_by_attempt': 1}
  section-2: {'section': 2, 'written_by_attempt': 1}
  section-3: {'section': 3, 'written_by_attempt': 1}
  section-4: {'section': 4, 'written_by_attempt': 2}
  section-5: {'section': 5, 'written_by_attempt': 2}
  section-6: {'section': 6, 'written_by_attempt': 2}
```

To do it by hand, use two terminals in the `examples/` folder.

In terminal 1, add a job and start a worker:

```bash
cd examples
resjobs enqueue build_report --db demo.db --payload '{"sections": 8}'
resjobs worker --db demo.db --module slow_task --heartbeat-interval 1 --stale-after 5
```

In terminal 2, after a few sections have been saved, kill the worker without letting it clean up, then look at the job:

```bash
cd examples
pkill -9 -f "resjobs worker"
resjobs status --db demo.db      # running 1, but no worker is left
resjobs show 1 --db demo.db      # the sections saved so far
```

Back in terminal 1, start the worker again with the same command. About five seconds after the last heartbeat, its reaper requeues the job, and the worker skips the saved sections and finishes the rest. `resjobs show 1 --db demo.db` then shows the full history: claimed, reaped with the reason, claimed again, succeeded.

## Limitations

- It needs one SQLite file on one machine. Every worker must open the same file on a local disk. SQLite's WAL mode uses shared memory, so it does not work across machines or over network filesystems such as NFS or SMB.
- It is not built for high throughput. SQLite allows one writer at a time, and every claim, heartbeat, result and status change is a short write transaction with `synchronous = FULL`. That is fine for jobs that take seconds or minutes, and a poor fit for many small jobs per second.
- Idle workers poll for new jobs every `poll_interval` seconds (default 0.5), so a new job can wait that long before it starts.
- Heartbeat age is measured with wall-clock time (`time.time()`). A large clock jump can make a healthy job look stale, or delay recovery of a dead one.
- Jobs run in threads inside a worker process. For CPU-heavy Python work, run more worker processes with a lower `concurrency` each.
- Nothing is cleaned up automatically: finished jobs, their results and their history stay in the file until you delete them.
- There are no priorities, schedules or job dependencies.

Other tools are a better fit when:

- Several machines need to share one queue, or you already run Postgres: a jobs table claimed with `SELECT ... FOR UPDATE SKIP LOCKED` follows the same pattern as this project, with many concurrent writers. Procrastinate is a Python library built that way.
- You need high throughput or low latency and already run Redis: RQ, Dramatiq or arq.
- You need routing, scheduled tasks, rate limits, chains of tasks and monitoring across many workers: Celery with RabbitMQ or Redis.

## Running the tests

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/ruff check .
.venv/bin/pytest
```

The suite finishes in well under a minute and makes no network calls. Some tests start real worker processes and send them SIGKILL and SIGTERM, so they are skipped on Windows. `tests/jobtasks.py` holds the handlers those processes run.

CI runs `ruff check`, `ruff format --check` and `pytest` on Python 3.11 and 3.12 on Ubuntu (`.github/workflows/ci.yml`).

## License

MIT. See [LICENSE](LICENSE).
