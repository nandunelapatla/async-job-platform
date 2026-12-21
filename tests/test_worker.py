import time

import pytest

from local.fake_aws import deliver_batch
from shared import job_types, queue, store
from shared.aws import queue_url, sqs
from worker import handler, reconciler


def run_until_idle(seconds=15):
    """Keep delivering until no messages are waiting, hidden or being retried."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not deliver_batch(handler.lambda_handler):
            depths = queue.depths()
            if depths["waiting"] == depths["inFlight"] == 0:
                return
            time.sleep(0.1)
    raise AssertionError(f"queue did not drain: {queue.depths()}")


@pytest.fixture
def fast_backoff(monkeypatch):
    monkeypatch.setattr(handler, "backoff_seconds", lambda base, attempt: 1)


def test_success_records_result_and_timing(client, submit):
    job_id = submit("word_count", {"text": "one two two"})
    run_until_idle()
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "SUCCEEDED"
    assert job["result"] == {"words": 3, "uniqueWords": 2}
    assert job["attempts"] == 1
    assert job["durationMs"] >= 0 and job["queueWaitMs"] >= 0


def test_duplicate_messages_run_the_job_once(submit, monkeypatch):
    runs = []
    monkeypatch.setitem(job_types.JOB_TYPES, "word_count",
                        lambda payload, attempt: runs.append(1) or {})
    job_id = submit("word_count")
    queue.send(job_id)
    queue.send(job_id)
    run_until_idle()
    assert len(runs) == 1
    assert int(store.get(job_id)["attempts"]) == 1


def test_message_is_kept_while_another_worker_runs_the_job(submit):
    job_id = submit("word_count", {"text": "a"})
    owner = store.claim(job_id)
    assert deliver_batch(handler.lambda_handler) == 1
    assert queue.depths()["inFlight"] == 1  # not deleted
    assert store.get(job_id)["leaseOwner"] == owner["leaseOwner"]


def test_expired_lease_is_reclaimed_and_old_worker_cannot_overwrite(submit, monkeypatch):
    job_id = submit("word_count", {"text": "a"})
    monkeypatch.setattr(store, "LEASE_MS", -1000)
    crashed = store.claim(job_id)
    monkeypatch.setattr(store, "LEASE_MS", 90_000)
    current = store.claim(job_id)
    assert not store.succeed(crashed, {}, 1)
    assert store.succeed(current, {}, 1)


def test_temporary_failure_is_retried(client, submit, fast_backoff):
    job_id = submit("flaky", {"failTimes": 2}, maxAttempts=3)
    run_until_idle()
    job = client.get(f"/jobs/{job_id}").json()
    assert (job["status"], job["attempts"]) == ("SUCCEEDED", 3)
    assert job["failureReason"] is None


def test_retry_limit_is_respected(client, submit, fast_backoff):
    job_id = submit("flaky", {"failTimes": 9}, maxAttempts=2)
    run_until_idle()
    job = client.get(f"/jobs/{job_id}").json()
    assert (job["status"], job["attempts"]) == ("DEAD_LETTERED", 2)
    assert "gave up after 2 attempts" in job["failureReason"]
    assert queue.depths()["deadLetter"] == 1


def test_one_bad_job_does_not_affect_its_batch(client, submit):
    good = [submit("word_count", {"text": "a"}) for _ in range(4)]
    bad = submit("always_fail")
    assert deliver_batch(handler.lambda_handler, 10) == 5
    assert {client.get(f"/jobs/{j}").json()["status"] for j in good} == {"SUCCEEDED"}
    dlq = client.get("/dlq").json()
    assert dlq["messagesInDlq"] == 1
    assert [j["jobId"] for j in dlq["jobs"]] == [bad]
    assert "simulated permanent failure" in dlq["jobs"][0]["failureReason"]


def test_replay_with_corrected_payload(client, submit):
    other = submit("always_fail")
    job_id = submit("word_count", {"text": 123})
    run_until_idle()
    assert client.get(f"/jobs/{job_id}").json()["status"] == "DEAD_LETTERED"

    response = client.post(f"/dlq/{job_id}/replay", json={"payload": {"text": "fixed now"}})
    assert response.status_code == 202 and response.json()["dlqMessageRemoved"]
    run_until_idle()
    job = client.get(f"/jobs/{job_id}").json()
    assert (job["status"], job["replays"], job["result"]["words"]) == ("SUCCEEDED", 1, 2)
    assert queue.depths()["deadLetter"] == 1
    assert store.get(other)["status"] == "DEAD_LETTERED"
    assert client.post(f"/dlq/{job_id}/replay").status_code == 409


def test_bulk_replay_respects_limit(client, submit, monkeypatch):
    ids = [submit("always_fail") for _ in range(14)]
    run_until_idle()
    monkeypatch.setitem(job_types.JOB_TYPES, "always_fail", lambda payload, attempt: {})
    assert client.post("/dlq/replay?limit=2").json() == {"replayed": 2}
    assert client.post("/dlq/replay").json() == {"replayed": 12}
    run_until_idle()
    assert {store.get(j)["status"] for j in ids} == {"SUCCEEDED"}
    assert queue.depths()["deadLetter"] == 0


def test_job_that_crashes_every_time_is_marked_dead(submit, monkeypatch):
    job_id = submit("word_count", {"text": "a"}, maxAttempts=5)
    with monkeypatch.context() as patch:
        patch.setattr(store, "LEASE_MS", -1000)
        for _ in range(5):
            store.claim(job_id)
    monkeypatch.setattr(reconciler, "CRASHED_AFTER_MS", -1000)
    assert reconciler.lambda_handler()["deadLettered"] == 1
    assert "crashed" in store.get(job_id)["failureReason"]


def test_crash_on_last_allowed_attempt_goes_to_dlq(submit, monkeypatch):
    job_id = submit("word_count", {"text": "a"}, maxAttempts=1)
    with monkeypatch.context() as patch:
        patch.setattr(store, "LEASE_MS", -1000)
        store.claim(job_id)
    run_until_idle()
    assert store.get(job_id)["status"] == "DEAD_LETTERED"
    assert queue.depths()["deadLetter"] == 1


def test_stale_retry_is_sent_again(submit, monkeypatch):
    job_id = submit("word_count", {"text": "a"})
    sqs().purge_queue(QueueUrl=queue_url())  # the message is lost
    store.retry_later(store.claim(job_id), "lost", 1)
    monkeypatch.setattr(reconciler, "STALE_AFTER_MS", -1000)
    assert reconciler.lambda_handler()["resent"] == 1
    run_until_idle()
    assert store.get(job_id)["status"] == "SUCCEEDED"


def test_malformed_message_is_not_deleted():
    sqs().send_message(QueueUrl=queue_url(), MessageBody="not json")
    assert deliver_batch(handler.lambda_handler) == 1
    assert queue.depths()["inFlight"] == 1


def test_backoff_doubles_and_is_capped(monkeypatch):
    monkeypatch.setattr(handler.random, "uniform", lambda low, high: 1)
    assert [handler.backoff_seconds(5, n) for n in (1, 2, 3)] == [5, 10, 20]
    assert handler.backoff_seconds(60, 5) == 300
