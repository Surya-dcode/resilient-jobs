"""Command line interface: ``resjobs enqueue | worker | status | reap | show``."""

from __future__ import annotations

import argparse
import datetime as dt
import importlib
import json
import logging
import os
import sys
from collections.abc import Sequence

from .queue import STATUSES, Queue
from .worker import Worker

DEFAULT_DB = os.environ.get("RESJOBS_DB", "jobs.db")


def _load_queue(spec: str, db: str | None) -> Queue:
    """Import ``package.module`` or ``package.module:attr`` and return its Queue."""
    # Console scripts do not put the current directory on sys.path, but
    # "run the worker from my project folder" is the normal way to use this.
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    module_name, _, attr = spec.partition(":")
    module = importlib.import_module(module_name)
    if attr:
        queue = getattr(module, attr)
        if not isinstance(queue, Queue):
            raise SystemExit(f"{spec} is not a resjobs.Queue")
    else:
        found = [v for v in vars(module).values() if isinstance(v, Queue)]
        if len(found) != 1:
            raise SystemExit(
                f"expected exactly one Queue in {module_name}, found {len(found)}; "
                f"use --module {module_name}:NAME"
            )
        queue = found[0]
    if db is not None and os.path.abspath(db) != os.path.abspath(queue.path):
        queue = queue.with_path(db)
    return queue


def _fmt_time(ts: float | None) -> str:
    if ts is None:
        return "-"
    return dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _cmd_enqueue(args: argparse.Namespace) -> int:
    try:
        payload = json.loads(args.payload)
    except json.JSONDecodeError as exc:
        print(f"--payload is not valid JSON: {exc}", file=sys.stderr)
        return 2
    queue = Queue(args.db)
    job_id = queue.enqueue(args.name, payload, max_attempts=args.max_attempts, delay=args.delay)
    print(job_id)
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    queue = _load_queue(args.module, args.db)
    worker = Worker(
        queue,
        concurrency=args.concurrency,
        poll_interval=args.poll_interval,
        heartbeat_interval=args.heartbeat_interval,
        stale_after=args.stale_after,
        shutdown_grace=args.grace,
    )
    worker.run(until_empty=args.until_empty)
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    counts = Queue(args.db).counts()
    if args.json:
        print(json.dumps(counts))
    else:
        for status in STATUSES:
            print(f"{status:<10} {counts[status]}")
    return 0


def _cmd_reap(args: argparse.Namespace) -> int:
    reaped = Queue(args.db).reap(args.stale_after)
    for item in reaped:
        print(f"job {item.job_id}: {item.action} ({item.reason})")
    if not reaped:
        print("no stale jobs")
    return 0


def _cmd_show(args: argparse.Namespace) -> int:
    queue = Queue(args.db)
    job = queue.get_job(args.job_id)
    if job is None:
        print(f"no job {args.job_id}", file=sys.stderr)
        return 1
    print(f"job {job.id}  {job.name}  {job.status}  attempt {job.attempts}/{job.max_attempts}")
    print(f"  payload     {json.dumps(job.payload)}")
    print(f"  lease owner {job.lease_owner or '-'}")
    print(f"  started     {_fmt_time(job.started_at)}")
    print(f"  heartbeat   {_fmt_time(job.heartbeat_at)}")
    print(f"  finished    {_fmt_time(job.finished_at)}")
    if job.last_error:
        last_line = job.last_error.strip().splitlines()[-1]
        print(f"  last error  {last_line}")
    results = queue.results(job.id)
    print(f"results ({len(results)})")
    for key, value in results.items():
        print(f"  {key} = {json.dumps(value)}")
    print("history")
    for at, kind, detail in queue.events(job.id):
        print(f"  {_fmt_time(at)}  {kind:<9} {detail or ''}".rstrip())
    return 0


def build_parser() -> argparse.ArgumentParser:
    db = argparse.ArgumentParser(add_help=False)
    db.add_argument(
        "--db", default=None, help=f"SQLite file (default: $RESJOBS_DB or {DEFAULT_DB})"
    )

    parser = argparse.ArgumentParser(prog="resjobs", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("enqueue", parents=[db], help="add a job")
    p.add_argument("name", help="handler name")
    p.add_argument("--payload", default="null", help="JSON payload (default: null)")
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--delay", type=float, default=0.0, help="seconds before the job may run")
    p.set_defaults(func=_cmd_enqueue)

    p = sub.add_parser("worker", parents=[db], help="run a worker")
    p.add_argument("--module", required=True, help="module that defines the Queue and handlers")
    p.add_argument("--concurrency", type=int, default=1)
    p.add_argument("--poll-interval", type=float, default=0.5)
    p.add_argument("--heartbeat-interval", type=float, default=5.0)
    p.add_argument("--stale-after", type=float, default=30.0)
    p.add_argument("--grace", type=float, default=30.0, help="seconds to wait for jobs on shutdown")
    p.add_argument(
        "--until-empty", action="store_true", help="exit when no job is queued or running"
    )
    p.set_defaults(func=_cmd_worker)

    p = sub.add_parser("status", parents=[db], help="count jobs by status")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=_cmd_status)

    p = sub.add_parser("reap", parents=[db], help="recover jobs whose worker stopped")
    p.add_argument("--stale-after", type=float, default=30.0)
    p.set_defaults(func=_cmd_reap)

    p = sub.add_parser("show", parents=[db], help="show one job, its results and history")
    p.add_argument("job_id", type=int)
    p.set_defaults(func=_cmd_show)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command != "worker" and args.db is None:
        args.db = DEFAULT_DB
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(threadName)s %(message)s",
    )
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
