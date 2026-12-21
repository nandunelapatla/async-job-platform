"""Lambda worker: processes batches of job messages from SQS."""
import json
import logging
import random
import time

from shared import queue, store
from shared.aws import queue_url, sqs
from shared.job_types import JOB_TYPES, PermanentError

log = logging.getLogger("worker")
log.setLevel(logging.INFO)

MAX_BACKOFF_SECONDS = 300


def lambda_handler(event, context=None):
    """Only the messages listed in the response are retried; the rest are deleted."""
    failed = []
    for record in event["Records"]:
        try:
            done = process(record)
        except Exception:
            # AWS call failed or the message is malformed. SQS redelivers it after the
            # visibility timeout and moves it to the DLQ if it keeps failing.
            log.exception("could not process message %s", record["messageId"])
            done = False
        if not done:
            failed.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failed}


def process(record: dict) -> bool:
    """Handle one message. True means it can be deleted from the queue."""
    job_id = queue.job_id_of(record["body"])
    if job_id is None:
        raise ValueError("message has no jobId")

    job = store.claim(job_id)
    if job is None:
        return _handle_unclaimable(job_id, record)

    attempt, max_attempts = int(job["attempts"]), int(job["maxAttempts"])
    if attempt > max_attempts:
        # The last allowed attempt crashed before it could record a result.
        return _dead_letter(job, "worker stopped before finishing the last attempt", 0)

    started = time.perf_counter()
    try:
        result = JOB_TYPES[job["type"]](json.loads(job["payload"]), attempt)
    except PermanentError as error:
        return _dead_letter(job, f"PermanentError: {error}", _since(started))
    except Exception as error:
        reason = f"{type(error).__name__}: {error}"
        if attempt >= max_attempts:
            return _dead_letter(job, f"{reason} (gave up after {attempt} attempts)",
                                _since(started))
        delay = backoff_seconds(int(job["backoffSeconds"]), attempt)
        store.retry_later(job, reason, _since(started))
        _delay_message(record, delay)
        _log("retrying", job, reason=reason, delaySeconds=delay)
        return False

    duration = _since(started)
    if store.succeed(job, result, duration):
        _log("succeeded", job, durationMs=duration)
    else:
        _log("lost_lease", job)
    return True


def backoff_seconds(base: int, attempt: int) -> int:
    """Doubles each attempt, with jitter so failed jobs don't all return together."""
    delay = min(base * 2 ** (attempt - 1), MAX_BACKOFF_SECONDS)
    return max(1, round(delay * random.uniform(0.8, 1.2)))


def _handle_unclaimable(job_id: str, record: dict) -> bool:
    job = store.get(job_id)
    if job is None:
        raise LookupError(f"job {job_id} does not exist")
    if job["status"] == store.RUNNING:
        # Another worker has it. Keep this message in case that worker crashes.
        remaining = (int(job["leaseUntil"]) - store.now_ms()) // 1000
        _delay_message(record, max(1, remaining + 5))
        return False
    _log("duplicate_skipped", job)
    return True


def _dead_letter(job: dict, reason: str, duration_ms: int) -> bool:
    # Send first: a crash in between leaves a duplicate DLQ message, not a lost job.
    queue.send_to_dlq(job["jobId"], reason)
    store.dead_letter(job, reason, duration_ms)
    _log("dead_lettered", job, reason=reason)
    return True


def _delay_message(record: dict, seconds: int) -> None:
    sqs().change_message_visibility(
        QueueUrl=queue_url(), ReceiptHandle=record["receiptHandle"], VisibilityTimeout=seconds)


def _since(started: float) -> int:
    return round((time.perf_counter() - started) * 1000)


def _log(event: str, job: dict, **extra) -> None:
    log.info(json.dumps({"event": event, "jobId": job["jobId"], "type": job["type"],
                         "attempt": int(job["attempts"]), **extra}))
