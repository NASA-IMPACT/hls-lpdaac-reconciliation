# pyright: reportTypedDictNotRequiredAccess=false
from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote_plus

import boto3

if TYPE_CHECKING:  # pragma: no cover
    from aws_lambda_typing.events import SQSEvent

sns_client = boto3.client("sns")


def handler(
    event: SQSEvent, _context: Any, *, topic_arn: str | None = None
) -> dict[str, list[dict[str, str]]]:
    """Publish a message to the LP DAAC SNS topic for each HLS inventory report.

    Each SQS message body is an S3 object-created event for an inventory report.
    Messages that fail are reported as batch item failures so that only they are
    retried.
    """

    topic_arn = topic_arn or os.environ["LPDAAC_REQUEST_TOPIC_ARN"]
    failures: list[dict[str, str]] = []

    for record in event["Records"]:
        try:
            publish_reports(json.loads(record["body"]), topic_arn)
        except Exception as e:
            print(f"Failed to process message {record['messageId']}: {e!r}")
            failures.append({"itemIdentifier": record["messageId"]})

    return {"batchItemFailures": failures}


def publish_reports(s3_event: dict[str, Any], topic_arn: str) -> None:
    # S3 sends a test event when a notification configuration is created.
    if s3_event.get("Event") == "s3:TestEvent":
        print(f"Skipping S3 test event: {s3_event}")
        return

    for s3_record in s3_event["Records"]:
        bucket = s3_record["s3"]["bucket"]["name"]
        key = unquote_plus(s3_record["s3"]["object"]["key"])
        message = {"report": {"uri": f"s3://{bucket}/{key}"}}

        print(f"Publishing HLS inventory report to SNS topic '{topic_arn}': {message}")

        sns_client.publish(TopicArn=topic_arn, Message=json.dumps(message))
