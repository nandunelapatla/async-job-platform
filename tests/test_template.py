"""Checks that settings in template.yaml agree with the code."""
from local.fake_aws import load_template
from shared import job_types, store
from worker import reconciler

RESOURCES = load_template()["Resources"]
WORKER = RESOURCES["WorkerFunction"]["Properties"]
QUEUE = RESOURCES["JobQueue"]["Properties"]


def test_timeouts_fit_together():
    timeout = WORKER["Timeout"]
    batch = WORKER["Events"]["Jobs"]["Properties"]["BatchSize"]
    assert QUEUE["VisibilityTimeout"] >= 6 * timeout
    assert timeout * 1000 < store.LEASE_MS < QUEUE["VisibilityTimeout"] * 1000
    assert batch * job_types.MAX_SLEEP_SECONDS < timeout
    assert reconciler.CRASHED_AFTER_MS > QUEUE["VisibilityTimeout"] * 1000


def test_receive_count_matches_code():
    assert QUEUE["RedrivePolicy"]["maxReceiveCount"] == reconciler.MAX_RECEIVES


def test_partial_batch_responses_are_on():
    trigger = WORKER["Events"]["Jobs"]["Properties"]
    assert trigger["FunctionResponseTypes"] == ["ReportBatchItemFailures"]
