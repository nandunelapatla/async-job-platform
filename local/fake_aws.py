"""An in-memory copy of the AWS resources, for tests and local runs.

Settings are read from template.yaml so they cannot drift from what gets deployed.
"""
import json
import os
from pathlib import Path

import yaml

from shared import aws

ROOT = Path(__file__).resolve().parent.parent


class _Loader(yaml.SafeLoader):
    """Reads CloudFormation tags such as !Ref as plain values."""


def _plain(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node, deep=True)
    return loader.construct_mapping(node, deep=True)


_Loader.add_multi_constructor("!", _plain)


def load_template() -> dict:
    return yaml.load((ROOT / "template.yaml").read_text(encoding="utf-8"), _Loader)


def set_fake_credentials() -> None:
    os.environ.update(AWS_ACCESS_KEY_ID="fake", AWS_SECRET_ACCESS_KEY="fake",
                      AWS_SESSION_TOKEN="fake", AWS_DEFAULT_REGION="us-east-1")
    os.environ.pop("AWS_PROFILE", None)


def create_resources() -> None:
    """Call this only while moto's mock_aws is active."""
    aws.dynamodb.cache_clear()
    aws.sqs.cache_clear()
    resources = load_template()["Resources"]
    queue = resources["JobQueue"]["Properties"]
    table = resources["JobsTable"]["Properties"]

    dlq_url = aws.sqs().create_queue(QueueName="jobs-dlq")["QueueUrl"]
    dlq_arn = aws.sqs().get_queue_attributes(
        QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    queue_url = aws.sqs().create_queue(QueueName="jobs", Attributes={
        "VisibilityTimeout": str(queue["VisibilityTimeout"]),
        "RedrivePolicy": json.dumps({
            "deadLetterTargetArn": dlq_arn,
            "maxReceiveCount": queue["RedrivePolicy"]["maxReceiveCount"]}),
    })["QueueUrl"]
    aws.dynamodb().create_table(
        TableName="jobs",
        **{k: table[k] for k in ("BillingMode", "AttributeDefinitions", "KeySchema",
                                 "GlobalSecondaryIndexes")})
    os.environ.update(TABLE_NAME="jobs", QUEUE_URL=queue_url, DLQ_URL=dlq_url)


def deliver_batch(handler, max_messages: int = 5) -> int:
    """Do what Lambda's SQS trigger does: receive, invoke, delete what succeeded."""
    url = aws.queue_url()
    messages = aws.sqs().receive_message(
        QueueUrl=url, MaxNumberOfMessages=max_messages).get("Messages", [])
    if messages:
        response = handler({"Records": [
            {"messageId": m["MessageId"], "receiptHandle": m["ReceiptHandle"], "body": m["Body"]}
            for m in messages]})
        failed = {item["itemIdentifier"] for item in response["batchItemFailures"]}
        for message in messages:
            if message["MessageId"] not in failed:
                aws.sqs().delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
    return len(messages)
