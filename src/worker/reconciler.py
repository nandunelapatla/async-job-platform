"""Scheduled Lambda that repairs jobs left behind by crashes or failed sends.

Re-sending is always safe because workers skip jobs that are finished or running.
"""
import logging

from shared import queue, store

log = logging.getLogger("reconciler")
log.setLevel(logging.INFO)

BATCH = 200
MAX_RECEIVES = 5  # matches maxReceiveCount in template.yaml
PENDING_AFTER_MS = 2 * 60_000
# SQS waits out the 6-minute visibility timeout before moving a crashed message to the DLQ.
CRASHED_AFTER_MS = 7 * 60_000
STALE_AFTER_MS = 60 * 60_000


def lambda_handler(event=None, context=None):
    now = store.now_ms()
    summary = {"sent": 0, "deadLettered": 0, "resent": 0}

    # Saved by the API but never confirmed as sent to SQS.
    for job in store.list_by_status(store.PENDING, BATCH, now - PENDING_AFTER_MS):
        queue.dispatch(job["jobId"])
        summary["sent"] += 1

    # Crashed on every delivery, so SQS itself moved the message to the DLQ.
    for job in store.list_by_status(store.RUNNING, BATCH, now - CRASHED_AFTER_MS):
        if int(job["attempts"]) >= MAX_RECEIVES:
            summary["deadLettered"] += store.dead_letter(
                job, "worker crashed or timed out on every attempt", 0)

    # Quiet for an hour: the message may be gone, so send another.
    for status in (store.RUNNING, store.RETRYING):
        for job in store.list_by_status(status, BATCH, now - STALE_AFTER_MS):
            if store.touch(job):
                queue.send(job["jobId"])
                summary["resent"] += 1

    log.info("reconciled: %s", summary)
    return summary
