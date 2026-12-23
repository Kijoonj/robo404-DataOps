"""Adapters for a single local broker and an immutable MinIO bucket."""

import os
from functools import lru_cache
import boto3
from botocore.exceptions import ClientError
from botocore.config import Config
from kafka import KafkaProducer
from shared.core import check_message, dump, require


def address():
    return os.environ["KAFKA_BOOTSTRAP_SERVERS"]


def bucket():
    return os.environ["S3_BUCKET"]


@lru_cache(None)
def s3():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"total_max_attempts": 3},
        ),
    )


def get(key):
    return s3().get_object(Bucket=bucket(), Key=key)["Body"].read()


def upload(key, data):
    try:
        s3().put_object(Bucket=bucket(), Key=key, Body=data, IfNoneMatch="*")
    except ClientError as e:
        if e.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    require(get(key) == data, "object_conflict")


@lru_cache(None)
def producer():
    return KafkaProducer(
        bootstrap_servers=address(),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=15000,
        max_block_ms=15000,
    )


def send(m):
    check_message(m)
    return (
        producer()
        .send(m["topic"], key=m["key"].encode(), value=dump(m["value"]).encode())
        .get(timeout=35)
    )
