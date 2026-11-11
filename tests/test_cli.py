import json

import pytest

from resjobs import SUCCEEDED, Queue
from resjobs.cli import main


def run(capsys, *argv):
    code = main(list(argv))
    out = capsys.readouterr().out
    return code, out


def test_enqueue_status_and_show(capsys, db_path):
    code, out = run(
        capsys, "enqueue", "resize", "--db", str(db_path), "--payload", '{"path": "a.png"}'
    )
    assert code == 0
    job_id = int(out.strip())

    job = Queue(db_path).get_job(job_id)
    assert job.name == "resize"
    assert job.payload == {"path": "a.png"}
    assert job.max_attempts == 3

    code, out = run(capsys, "status", "--db", str(db_path))
    assert code == 0
    assert out.split() == ["queued", "1", "running", "0", "succeeded", "0", "failed", "0"]

    code, out = run(capsys, "status", "--db", str(db_path), "--json")
    assert json.loads(out) == {"queued": 1, "running": 0, "succeeded": 0, "failed": 0}

    code, out = run(capsys, "show", str(job_id), "--db", str(db_path))
    assert code == 0
    assert "resize" in out
    assert "enqueued" in out


def test_enqueue_rejects_invalid_json(capsys, db_path):
    assert main(["enqueue", "x", "--db", str(db_path), "--payload", "{nope"]) == 2


def test_reap_command(capsys, db_path):
    q = Queue(db_path)
    q.register("task", lambda ctx, p: None)
    q.enqueue("task")
    q.claim("gone")

    code, out = run(capsys, "reap", "--db", str(db_path), "--stale-after", "60")
    assert code == 0
    assert "no stale jobs" in out

    with q._write() as conn:  # age the heartbeat instead of sleeping
        conn.execute("UPDATE jobs SET heartbeat_at = heartbeat_at - 120")
    code, out = run(capsys, "reap", "--db", str(db_path), "--stale-after", "60")
    assert "requeued" in out
    assert "heartbeat lost" in out


def test_worker_command_runs_jobs_from_a_module(capsys, db_path, log_path, monkeypatch):
    monkeypatch.setenv("RESJOBS_TEST_LOG", str(log_path))
    q = Queue(db_path)
    ids = [q.enqueue("quick") for _ in range(3)]
    code = main(
        [
            "worker", "--db", str(db_path), "--module", "jobtasks", "--until-empty",
            "--poll-interval", "0.01", "--concurrency", "2",
        ]
    )  # fmt: skip
    assert code == 0
    assert all(q.get_job(i).status == SUCCEEDED for i in ids)


def test_worker_command_needs_one_queue(db_path):
    with pytest.raises(SystemExit):
        main(["worker", "--db", str(db_path), "--module", "json"])
