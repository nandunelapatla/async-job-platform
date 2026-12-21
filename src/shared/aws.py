"""AWS clients and resource names, created on first use."""
import os
from functools import lru_cache

import boto3
from botocore.config import Config

_CONFIG = Config(max_pool_connections=50, retries={"mode": "standard", "max_attempts": 4})


@lru_cache
def dynamodb():
    # The resource's client accepts plain Python types and is thread-safe.
    return boto3.resource("dynamodb", config=_CONFIG).meta.client


@lru_cache
def sqs():
    return boto3.client("sqs", config=_CONFIG)


def table_name() -> str:
    return os.environ["TABLE_NAME"]


def queue_url() -> str:
    return os.environ["QUEUE_URL"]


def dlq_url() -> str:
    return os.environ["DLQ_URL"]
