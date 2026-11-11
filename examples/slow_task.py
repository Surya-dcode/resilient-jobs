"""A slow job that saves its progress one step at a time.

Run a worker for it from this folder:

    resjobs enqueue build_report --db demo.db --payload '{"sections": 8}'
    resjobs worker --db demo.db --module slow_task --heartbeat-interval 1 --stale-after 5

Kill the worker with kill -9 partway through, start it again, and it picks the
job back up after about five seconds, skipping the sections that were saved.
"""

import time

from resjobs import Queue

queue = Queue("demo.db")


@queue.handler("build_report")
def build_report(ctx, payload):
    sections = payload.get("sections", 8)
    seconds = payload.get("seconds_per_section", 1.0)
    tag = f"[job {ctx.job_id} attempt {ctx.attempt}]"

    for i in range(1, sections + 1):
        key = f"section-{i}"
        if ctx.already_done(key):
            print(f"{tag} {key} was saved by an earlier attempt, skipping", flush=True)
            continue
        print(f"{tag} writing {key}...", flush=True)
        time.sleep(seconds)  # stands in for real work: an API call, a render, a file upload
        ctx.save_result(key, {"section": i, "written_by_attempt": ctx.attempt})
        print(f"{tag} saved {key}", flush=True)

    print(f"{tag} all {sections} sections done", flush=True)
