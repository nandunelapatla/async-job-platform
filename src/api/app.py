"""Job submission and tracking API."""
import hashlib
import json
import logging
import os
import secrets
import uuid
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Security
from fastapi.responses import FileResponse
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, ConfigDict, Field, field_validator

from shared import queue, store
from shared.job_types import JOB_TYPES

log = logging.getLogger("api")
API_KEY = os.environ["API_KEY"]  # refuse to start without one
if len(API_KEY) < 16:
    raise RuntimeError("API_KEY must be at least 16 characters")

MAX_PAYLOAD_BYTES = 64 * 1024
JOB_NAMESPACE = uuid.UUID("6f0c3c52-6a0e-4b64-9d0e-0d5d2f1f7a11")
JobType = Literal[tuple(JOB_TYPES)]
key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_key(key: Annotated[str | None, Security(key_header)]):
    if key is None or not secrets.compare_digest(key.encode(), API_KEY.encode()):
        raise HTTPException(401, "missing or wrong X-API-Key header")


def check_payload(payload: dict | None) -> dict | None:
    if payload is not None and len(json.dumps(payload).encode()) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload must be at most {MAX_PAYLOAD_BYTES} bytes")
    return payload


class RetryPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    maxAttempts: int = Field(3, ge=1, le=5)
    backoffSeconds: int = Field(5, ge=1, le=60)


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: JobType
    payload: dict[str, Any] = {}
    retry: RetryPolicy = RetryPolicy()

    _payload_size = field_validator("payload")(check_payload)


class ReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    payload: dict[str, Any] | None = None

    _payload_size = field_validator("payload")(check_payload)


app = FastAPI(title="Async Job Platform")
protected = [Depends(require_key)]


def dispatch_or_defer(job_id: str) -> None:
    try:
        queue.dispatch(job_id)
    except Exception:
        # The job is already saved, so the reconciler will send it.
        log.exception("could not queue job %s yet", job_id)


def find_job(job_id: str) -> dict:
    job = store.get(job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    return job


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(Path(__file__).with_name("dashboard.html"))


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/jobs", status_code=202, dependencies=protected)
def submit_job(
    request: JobRequest,
    idempotency_key: Annotated[str | None, Header(min_length=1, max_length=200)] = None,
):
    """Save a job, queue it and return its tracking ID straight away."""
    fingerprint = hashlib.sha256(
        json.dumps(request.model_dump(), sort_keys=True).encode()).hexdigest()
    # The same idempotency key always produces the same job ID.
    job_id = str(uuid.uuid5(JOB_NAMESPACE, idempotency_key) if idempotency_key else uuid.uuid4())

    created = store.create(job_id, request.type, request.payload, request.retry.maxAttempts,
                           request.retry.backoffSeconds, fingerprint)
    if not created:
        existing = find_job(job_id)
        if existing["fingerprint"] != fingerprint:
            raise HTTPException(409, "this Idempotency-Key was used for a different job")
        if existing["status"] != store.PENDING:
            return {"jobId": job_id, "duplicate": True, "statusUrl": f"/jobs/{job_id}"}

    dispatch_or_defer(job_id)
    return {"jobId": job_id, "duplicate": not created, "statusUrl": f"/jobs/{job_id}"}


@app.get("/jobs/{job_id}", dependencies=protected)
def get_job(job_id: str):
    return store.to_view(find_job(job_id))


@app.get("/jobs", dependencies=protected)
def list_jobs(status: Literal[store.ALL_STATUSES],
              limit: Annotated[int, Query(ge=1, le=100)] = 25):
    """The most recently updated jobs in one status."""
    return {"jobs": [store.to_view(job) for job in store.list_by_status(status, limit)]}


@app.get("/stats", dependencies=protected)
def stats():
    return {"jobs": store.count_by_status(), "queue": queue.depths()}


@app.get("/dlq", dependencies=protected)
def inspect_dlq(limit: Annotated[int, Query(ge=1, le=100)] = 25):
    """Dead-lettered jobs with their failure reasons, plus the DLQ message count."""
    jobs = store.list_by_status(store.DEAD_LETTERED, limit)
    return {"messagesInDlq": queue.depths()["deadLetter"],
            "jobs": [store.to_view(job) for job in jobs]}


@app.post("/dlq/{job_id}/replay", status_code=202, dependencies=protected)
def replay_job(job_id: str, request: ReplayRequest | None = None):
    """Run a dead-lettered job again, optionally with a corrected payload."""
    job = find_job(job_id)
    if not store.reset_for_replay(job_id, request.payload if request else None):
        raise HTTPException(
            409, f"only dead-lettered jobs can be replayed; this one is {job['status']}")
    # Remove the old message first, or a quick second failure could be removed with it.
    removed = queue.remove_job_from_dlq(job_id)
    dispatch_or_defer(job_id)
    return {"jobId": job_id, "dlqMessageRemoved": removed}


@app.post("/dlq/replay", status_code=202, dependencies=protected)
def replay_batch(limit: Annotated[int, Query(ge=1, le=100)] = 100):
    """Replay up to `limit` messages from the DLQ."""
    replayed = handled = 0
    while handled < limit:
        messages = queue.receive_dlq(min(10, limit - handled))
        if not messages:
            break
        for message in messages:
            handled += 1
            job_id = queue.job_id_of(message["Body"])
            job = store.get(job_id) if job_id else None
            if job is None or job["status"] == store.RUNNING:
                # Not one of our jobs, or a crash the reconciler has not marked yet.
                continue
            if store.reset_for_replay(job_id):
                dispatch_or_defer(job_id)
                replayed += 1
            queue.delete_from_dlq(message)
    return {"replayed": replayed}
