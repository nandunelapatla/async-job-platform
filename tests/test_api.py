import pytest

from shared import queue, store


def test_submit_returns_tracking_id_and_queues_job(client, submit):
    job_id = submit("word_count", {"text": "a b"})
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "QUEUED"
    assert job["payload"] == {"text": "a b"}
    assert queue.depths()["waiting"] == 1


@pytest.mark.parametrize("method,path", [
    ("GET", "/stats"), ("GET", "/dlq"), ("GET", "/jobs?status=QUEUED"), ("GET", "/jobs/x"),
    ("POST", "/jobs"), ("POST", "/dlq/x/replay"), ("POST", "/dlq/replay"),
])
@pytest.mark.parametrize("key", ["", "wrong"])
def test_key_is_required(client, method, path, key):
    assert client.request(method, path, headers={"X-API-Key": key}).status_code == 401


@pytest.mark.parametrize("body", [
    {"type": "unknown"},
    {"type": "flaky", "retry": {"maxAttempts": 6}},
    {"type": "flaky", "retry": {"backoffSeconds": 0}},
    {"type": "flaky", "extra": 1},
    {"type": "word_count", "payload": {"text": "x" * 70_000}},
])
def test_bad_requests_are_rejected(client, body):
    assert client.post("/jobs", json=body).status_code == 422


def test_unknown_job_is_404(client):
    assert client.get("/jobs/nope").status_code == 404


def test_idempotency_key_creates_one_job(client, submit):
    headers = {"Idempotency-Key": "order-1"}
    first = submit("word_count", {"text": "a"}, headers)
    assert submit("word_count", {"text": "a"}, headers) == first
    assert queue.depths()["waiting"] == 1
    clash = client.post("/jobs", headers=headers, json={"type": "always_fail"})
    assert clash.status_code == 409


def test_job_is_kept_when_sqs_is_down_and_sent_later(submit, monkeypatch):
    from worker import reconciler

    def broken(job_id):
        raise ConnectionError("SQS is down")

    with monkeypatch.context() as patch:
        patch.setattr(queue, "send", broken)
        job_id = submit("word_count", {"text": "a"})
    assert store.get(job_id)["status"] == "PENDING"

    assert reconciler.lambda_handler()["sent"] == 0  # too recent to touch
    monkeypatch.setattr(reconciler, "PENDING_AFTER_MS", -1000)
    assert reconciler.lambda_handler()["sent"] == 1
    assert store.get(job_id)["status"] == "QUEUED"
    assert queue.depths()["waiting"] == 1
