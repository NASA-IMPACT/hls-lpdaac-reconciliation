from __future__ import annotations

import json
import time

from mypy_boto3_s3 import S3Client
from mypy_boto3_sqs import SQSClient
from mypy_boto3_sqs.type_defs import MessageTypeDef


def test_request_handler(
    s3: S3Client,
    sqs: SQSClient,
    hls_inventory_reports_bucket: str,
    lpdaac_request_queue_url: str,
) -> None:
    key = "inventory.rpt"

    # Write S3 inventory report file (contents don't matter)
    s3.put_object(Bucket=hls_inventory_reports_bucket, Key=key, Body=bytes())

    # Read message from SQS queue that is subscribed to SNS topic to which the handler
    # should have published a message indicating the location of the inventory report.
    # The handler reads S3 notifications from a queue, which adds polling delay, so
    # keep polling until a message arrives or the deadline passes.
    # Set MaxNumberOfMessages > 1 to test that only 1 message was published
    deadline = time.monotonic() + 120
    messages: list[MessageTypeDef] = []

    while not messages and time.monotonic() < deadline:
        result = sqs.receive_message(
            QueueUrl=lpdaac_request_queue_url, MaxNumberOfMessages=2, WaitTimeSeconds=20
        )
        messages = result.get("Messages", [])

    for message in messages:
        receipt = message["ReceiptHandle"]  # pyright: ignore[reportTypedDictNotRequiredAccess]

        sqs.delete_message(QueueUrl=lpdaac_request_queue_url, ReceiptHandle=receipt)

    assert len(messages) == 1

    body = json.loads(messages[0].get("Body") or "{}")
    message = json.loads(body.get("Message"))

    assert message == {"report": {"uri": f"s3://{hls_inventory_reports_bucket}/{key}"}}
