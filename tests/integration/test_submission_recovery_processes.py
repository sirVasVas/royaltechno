from __future__ import annotations

import multiprocessing
import time

from royaltechno.api_v1 import APIError
from royaltechno.job_service import JobService, _digest
from royaltechno.policy import Policy
from royaltechno.state import StateStore, key_fingerprint

KEY = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"
BODY = {"model": "m", "input": {"prompt": "persisted"}}


class _IdempotentAPIScheduler:
    def __init__(self, path):
        self.state = StateStore(path)

    def request(self, method, path, *, headers=None, **kwargs):
        if path == "/models":
            return 200, {"data": [{"api_name": "m", "media_type": "image"}]}, {}
        if path == "/account":
            return (
                200,
                {
                    "data": {
                        "account_id": "acct-1",
                        "limits": {
                            "recommended_max_in_flight": 20,
                            "wallet_concurrency": 20,
                        },
                    }
                },
                {},
            )
        if path == "/jobs":
            idem_key = headers["Idempotency-Key"]
            with self.state.transaction() as db:
                row = db.execute(
                    "SELECT count FROM integration_posts WHERE idem_key=?",
                    (idem_key,),
                ).fetchone()
                count = int(row[0]) + 1 if row else 1
                db.execute(
                    """INSERT INTO integration_posts(idem_key,count) VALUES (?,?)
                    ON CONFLICT(idem_key) DO UPDATE SET count=excluded.count""",
                    (idem_key, count),
                )
                db.execute(
                    "INSERT OR IGNORE INTO integration_jobs(idem_key,job_id) "
                    "VALUES (?,?)",
                    (idem_key, "job-shared"),
                )
            if count == 1:
                raise APIError({"code": "http_timeout", "message": "lost response"})
            return 201, {"id": "job-shared", "model": "m", "status": "queued"}, {}
        raise AssertionError(f"Unexpected request: {method} {path}")


def _submit_worker(path, key, results):
    state = StateStore(path)
    scheduler = _IdempotentAPIScheduler(path)
    result = JobService(scheduler, state, Policy(), "same-key").submit(BODY, key)
    results.put(result)


def _seed_unknown_submission(state):
    state.create_submission(
        KEY,
        key_fingerprint("same-key"),
        _digest({"api_version": "v1", "body": BODY}),
        BODY,
        time.time(),
        "image",
        account_scope="acct-1",
        family_scope="family-1",
    )
    with state.transaction() as db:
        db.execute(
            "UPDATE submissions SET state='ambiguous' WHERE idempotency_key=?", (KEY,)
        )
        db.execute(
            "CREATE TABLE integration_posts(idem_key TEXT PRIMARY KEY, count INTEGER)"
        )
        db.execute(
            "CREATE TABLE integration_jobs(idem_key TEXT PRIMARY KEY, job_id TEXT)"
        )


def test_lost_response_recovers_after_a_new_process_with_original_uuid(tmp_path):
    path = str(tmp_path / "state.sqlite3")
    state = StateStore(path)
    _seed_unknown_submission(state)
    context = multiprocessing.get_context("fork")
    results = context.Queue()
    first = context.Process(target=_submit_worker, args=(path, KEY, results))
    first.start()
    first.join(timeout=5)
    assert first.exitcode == 0
    assert results.get(timeout=2)["outcome"] == "ambiguous"

    second = context.Process(target=_submit_worker, args=(path, KEY, results))
    second.start()
    second.join(timeout=5)
    assert second.exitcode == 0
    recovered = results.get(timeout=2)
    assert recovered["job_id"] == "job-shared"
    assert recovered["idempotency_key"] == KEY
    with state.connect() as db:
        posts = db.execute(
            "SELECT count FROM integration_posts WHERE idem_key=?", (KEY,)
        ).fetchone()[0]
        created = db.execute("SELECT COUNT(*) FROM integration_jobs").fetchone()[0]
    assert posts == 2
    assert created == 1


def test_concurrent_retries_send_one_post_and_return_same_job(tmp_path):
    path = str(tmp_path / "state.sqlite3")
    state = StateStore(path)
    _seed_unknown_submission(state)
    with state.transaction() as db:
        db.execute("INSERT INTO integration_posts VALUES (?, 1)", (KEY,))
        db.execute("INSERT INTO integration_jobs VALUES (?, ?)", (KEY, "job-shared"))
    context = multiprocessing.get_context("fork")
    results = context.Queue()
    processes = [
        context.Process(target=_submit_worker, args=(path, KEY, results))
        for _ in range(2)
    ]
    for process in processes:
        process.start()
    outcomes = [results.get(timeout=5) for _ in processes]
    for process in processes:
        process.join(timeout=5)
        assert process.exitcode == 0
    assert {result["job_id"] for result in outcomes} == {"job-shared"}
    with state.connect() as db:
        posts = db.execute(
            "SELECT count FROM integration_posts WHERE idem_key=?", (KEY,)
        ).fetchone()[0]
    assert posts == 2
