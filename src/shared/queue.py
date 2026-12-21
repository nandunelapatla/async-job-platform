"""Sending jobs to SQS and working with the dead-letter queue."""
import json

from shared import store
from shared.aws import dlq_url, queue_url, sqs

# Hides DLQ messages briefly while we look through them.
DLQ_PEEK_SECONDS = 30


def send(job_id: str) -> None:
    sqs().send_message(QueueUrl=queue_url(), MessageBody=json.dumps({"jobId": job_id}))


def dispatch(job_id: str) -> None:
    """Send a PENDING job. If this fails the job stays PENDING and the reconciler re-sends it."""
    send(job_id)
    store.mark_queued(job_id)


def send_to_dlq(job_id: str, reason: str) -> None:
    sqs().send_message(
        QueueUrl=dlq_url(),
        MessageBody=json.dumps({"jobId": job_id, "reason": reason[:1000]}),
    )


def job_id_of(body: str) -> str | None:
    try:
        job_id = json.loads(body)["jobId"]
    except (ValueError, KeyError, TypeError):
        return None
    return job_id if isinstance(job_id, str) and job_id else None


def receive_dlq(count: int = 10) -> list[dict]:
    return sqs().receive_message(
        QueueUrl=dlq_url(), MaxNumberOfMessages=count,
        VisibilityTimeout=DLQ_PEEK_SECONDS, WaitTimeSeconds=1,
    ).get("Messages", [])


def delete_from_dlq(message: dict) -> None:
    sqs().delete_message(QueueUrl=dlq_url(), ReceiptHandle=message["ReceiptHandle"])


def remove_job_from_dlq(job_id: str, max_batches: int = 20) -> bool:
    """Find and delete one job's DLQ message. SQS has no lookup by ID, so this searches."""
    others = []
    found = False
    for _ in range(max_batches):
        messages = receive_dlq()
        if not messages:
            break
        for message in messages:
            if job_id_of(message["Body"]) == job_id:
                delete_from_dlq(message)
                found = True
            else:
                others.append(message)
        if found:
            break
    for message in others:  # make the rest visible again straight away
        sqs().change_message_visibility(
            QueueUrl=dlq_url(), ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0)
    return found


def depths() -> dict[str, int]:
    def read(url):
        attributes = sqs().get_queue_attributes(QueueUrl=url, AttributeNames=[
            "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
        return (int(attributes["ApproximateNumberOfMessages"]),
                int(attributes["ApproximateNumberOfMessagesNotVisible"]))

    waiting, in_flight = read(queue_url())
    dlq_waiting, dlq_in_flight = read(dlq_url())
    return {"waiting": waiting, "inFlight": in_flight, "deadLetter": dlq_waiting + dlq_in_flight}
