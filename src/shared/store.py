"""Job records in DynamoDB.

Every state change is a conditional write, so duplicate or late messages
cannot move a job into the wrong state.

    PENDING -> QUEUED -> RUNNING -> SUCCEEDED
                          |   ^
                          v   |
                        RETRYING
                          |
                          v
                     DEAD_LETTERED -> (replay) -> PENDING
"""
import json
import time
import uuid

from botocore.exceptions import ClientError

from shared.aws import dynamodb, table_name

PENDING = "PENDING"  # saved, not yet confirmed as sent to SQS
QUEUED = "QUEUED"
RUNNING = "RUNNING"
RETRYING = "RETRYING"
SUCCEEDED = "SUCCEEDED"
DEAD_LETTERED = "DEAD_LETTERED"
ALL_STATUSES = (PENDING, QUEUED, RUNNING, RETRYING, SUCCEEDED, DEAD_LETTERED)

STATUS_INDEX = "status-updatedAt"
LEASE_MS = 90_000  # must be longer than the worker's Lambda timeout (60s)
KEEP_SECONDS = 30 * 24 * 3600


def now_ms() -> int:
    return int(time.time() * 1000)


def _update(job_id: str, expression: str, condition: str, values: dict) -> dict | None:
    """Conditional update. Returns the new item, or None if the condition failed."""
    try:
        return dynamodb().update_item(
            TableName=table_name(),
            Key={"jobId": job_id},
            UpdateExpression=expression,
            ConditionExpression=condition,
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues=values,
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return None
        raise


def create(job_id: str, job_type: str, payload: dict, max_attempts: int,
           backoff_seconds: int, fingerprint: str) -> bool:
    """Save a new job. Returns False if the ID already exists."""
    now = now_ms()
    try:
        dynamodb().put_item(
            TableName=table_name(),
            Item={
                "jobId": job_id,
                "type": job_type,
                "payload": json.dumps(payload),
                "status": PENDING,
                "attempts": 0,
                "maxAttempts": max_attempts,
                "backoffSeconds": backoff_seconds,
                "fingerprint": fingerprint,
                "createdAt": now,
                "queuedAt": now,
                "updatedAt": now,
                "expiresAt": now // 1000 + KEEP_SECONDS,
            },
            ConditionExpression="attribute_not_exists(jobId)",
        )
        return True
    except ClientError as error:
        if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def get(job_id: str) -> dict | None:
    return dynamodb().get_item(
        TableName=table_name(), Key={"jobId": job_id}, ConsistentRead=True
    ).get("Item")


def mark_queued(job_id: str) -> None:
    # A fast worker may already have claimed the job; the condition leaves it alone.
    _update(job_id, "SET #s = :queued, updatedAt = :now", "#s = :pending",
            {":queued": QUEUED, ":pending": PENDING, ":now": now_ms()})


def claim(job_id: str) -> dict | None:
    """Take a job for processing. None means it is finished, missing or being run."""
    now = now_ms()
    return _update(
        job_id,
        "SET #s = :running, leaseOwner = :owner, leaseUntil = :lease, updatedAt = :now, "
        "startedAt = :now, firstStartedAt = if_not_exists(firstStartedAt, :now), "
        "attempts = attempts + :one",
        "#s IN (:pending, :queued, :retrying) OR (#s = :running AND leaseUntil < :now)",
        {":running": RUNNING, ":pending": PENDING, ":queued": QUEUED, ":retrying": RETRYING,
         ":owner": str(uuid.uuid4()), ":lease": now + LEASE_MS, ":now": now, ":one": 1},
    )


_OWNED = "#s = :running AND leaseOwner = :owner"


def succeed(job: dict, result: dict, duration_ms: int) -> bool:
    now = now_ms()
    return _update(
        job["jobId"],
        "SET #s = :new, jobResult = :result, durationMs = :ms, finishedAt = :now, updatedAt = :now "
        "REMOVE failureReason",
        _OWNED,
        {":new": SUCCEEDED, ":result": json.dumps(result), ":ms": duration_ms, ":now": now,
         ":running": RUNNING, ":owner": job["leaseOwner"]},
    ) is not None


def retry_later(job: dict, reason: str, duration_ms: int) -> bool:
    return _update(
        job["jobId"],
        "SET #s = :new, failureReason = :why, durationMs = :ms, updatedAt = :now",
        _OWNED,
        {":new": RETRYING, ":why": reason[:1000], ":ms": duration_ms, ":now": now_ms(),
         ":running": RUNNING, ":owner": job["leaseOwner"]},
    ) is not None


def dead_letter(job: dict, reason: str, duration_ms: int) -> bool:
    now = now_ms()
    return _update(
        job["jobId"],
        "SET #s = :new, failureReason = :why, durationMs = :ms, finishedAt = :now, "
        "updatedAt = :now",
        _OWNED,
        {":new": DEAD_LETTERED, ":why": reason[:1000], ":ms": duration_ms, ":now": now,
         ":running": RUNNING, ":owner": job["leaseOwner"]},
    ) is not None


def reset_for_replay(job_id: str, payload: dict | None = None) -> bool:
    """Move a dead-lettered job back to PENDING, optionally with a corrected payload."""
    now = now_ms()
    values = {":pending": PENDING, ":dead": DEAD_LETTERED, ":zero": 0, ":one": 1, ":now": now}
    fix = ""
    if payload is not None:
        fix = ", payload = :payload"
        values[":payload"] = json.dumps(payload)
    return _update(
        job_id,
        "SET #s = :pending, attempts = :zero, queuedAt = :now, updatedAt = :now, "
        f"replays = if_not_exists(replays, :zero) + :one{fix} "
        "REMOVE firstStartedAt, startedAt, finishedAt, leaseOwner, leaseUntil",
        "#s = :dead",
        values,
    ) is not None


def touch(job: dict) -> bool:
    """Record that a stale job was re-sent, unless it has moved on since it was read."""
    return _update(job["jobId"], "SET updatedAt = :now", "#s = :same AND updatedAt = :seen",
                   {":now": now_ms(), ":same": job["status"], ":seen": job["updatedAt"]}) is not None


def list_by_status(status: str, limit: int, older_than_ms: int | None = None) -> list[dict]:
    """Summaries of jobs in one status: newest first, or oldest first with older_than_ms."""
    query = {
        "TableName": table_name(),
        "IndexName": STATUS_INDEX,
        "KeyConditionExpression": "#s = :status",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {":status": status},
        "ScanIndexForward": False,
        "Limit": limit,
    }
    if older_than_ms is not None:
        query["KeyConditionExpression"] += " AND updatedAt < :cutoff"
        query["ExpressionAttributeValues"][":cutoff"] = older_than_ms
        query["ScanIndexForward"] = True
    return dynamodb().query(**query)["Items"]


def count_by_status() -> dict[str, int]:
    counts = {}
    for status in ALL_STATUSES:
        pages = dynamodb().get_paginator("query").paginate(
            TableName=table_name(), IndexName=STATUS_INDEX, Select="COUNT",
            KeyConditionExpression="#s = :status",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":status": status},
        )
        counts[status] = sum(page["Count"] for page in pages)
    return counts


def to_view(job: dict) -> dict:
    """The JSON shape returned by the API."""
    def number(name):
        return int(job[name]) if name in job else None

    started = number("firstStartedAt")
    queued = number("queuedAt")
    view = {
        "jobId": job["jobId"],
        "type": job["type"],
        "status": job["status"],
        "attempts": number("attempts"),
        "maxAttempts": number("maxAttempts"),
        "replays": number("replays") or 0,
        "failureReason": job.get("failureReason"),
        "createdAt": number("createdAt"),
        "updatedAt": number("updatedAt"),
        "finishedAt": number("finishedAt"),
        "durationMs": number("durationMs"),
        "queueWaitMs": max(0, started - queued) if started and queued else None,
    }
    # Summaries read from the index leave out the payload and result.
    if "payload" in job:
        view["payload"] = json.loads(job["payload"])
        view["result"] = json.loads(job["jobResult"]) if "jobResult" in job else None
    return view
