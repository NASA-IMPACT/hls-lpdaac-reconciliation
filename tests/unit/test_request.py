# pyright: reportTypedDictNotRequiredAccess=false
import json

from aws_lambda_typing.events import S3Event, SQSEvent
from mypy_boto3_sns.service_resource import Topic
from mypy_boto3_sqs.service_resource import Queue


def make_s3_event(*, bucket: str, key: str) -> S3Event:
    # Only the bucket name and object key are populated, as nothing else is read.
    return {"Records": [{"s3": {"bucket": {"name": bucket}, "object": {"key": key}}}]}  # type: ignore[typeddict-item]


def make_sqs_event(*bodies: str) -> SQSEvent:
    # Only "messageId" and "body" are read, so other fields hold dummy values.
    return {
        "Records": [
            {
                "messageId": f"msg-{i}",
                "receiptHandle": "EXAMPLE",
                "body": body,
                "attributes": {},
                "messageAttributes": {},
                "md5OfBody": "EXAMPLE",
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:123456789012:requests",
                "awsRegion": "us-east-1",
            }
            for i, body in enumerate(bodies)
        ]
    }


def published_uris(sns_topic: Topic, sqs_queue: Queue) -> list[str]:
    messages = sqs_queue.receive_messages(MaxNumberOfMessages=10, WaitTimeSeconds=1)
    return [
        json.loads(json.loads(message.body)["Message"])["report"]["uri"]
        for message in messages
    ]


def subscribe(sns_topic: Topic, sqs_queue: Queue) -> None:
    # Subscribe to the topic with an SQS queue so we can confirm that the handler
    # published a message to the topic by reading the message from the queue.
    sns_topic.subscribe(Protocol="sqs", Endpoint=sqs_queue.attributes["QueueArn"])


def test_request(s3_event: S3Event, sns_topic: Topic, sqs_queue: Queue) -> None:
    # Import here (rather than at top level) to ensure AWS mocks are established.
    # See http://docs.getmoto.org/en/latest/docs/getting_started.html#what-about-those-pesky-imports
    from hls_lpdaac_reconciliation.request.index import handler

    subscribe(sns_topic, sqs_queue)
    result = handler(
        make_sqs_event(json.dumps(s3_event)), None, topic_arn=sns_topic.arn
    )

    assert result == {"batchItemFailures": []}
    assert published_uris(sns_topic, sqs_queue) == [
        "s3://impact-hls-inventories/reconciliation_reports/2022100/HLS_reconcile_2022100_2.0.rpt"
    ]


def test_request_publishes_each_report(sns_topic: Topic, sqs_queue: Queue) -> None:
    from hls_lpdaac_reconciliation.request.index import handler

    event = make_sqs_event(
        json.dumps(make_s3_event(bucket="bkt", key="reports/a.rpt")),
        json.dumps(make_s3_event(bucket="bkt", key="reports/b.rpt")),
    )

    subscribe(sns_topic, sqs_queue)
    result = handler(event, None, topic_arn=sns_topic.arn)

    assert result == {"batchItemFailures": []}
    assert sorted(published_uris(sns_topic, sqs_queue)) == [
        "s3://bkt/reports/a.rpt",
        "s3://bkt/reports/b.rpt",
    ]


def test_request_skips_s3_test_event(sns_topic: Topic, sqs_queue: Queue) -> None:
    from hls_lpdaac_reconciliation.request.index import handler

    body = json.dumps(
        {"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "bkt"}
    )

    subscribe(sns_topic, sqs_queue)
    result = handler(make_sqs_event(body), None, topic_arn=sns_topic.arn)

    assert result == {"batchItemFailures": []}
    assert published_uris(sns_topic, sqs_queue) == []


def test_request_decodes_object_key(sns_topic: Topic, sqs_queue: Queue) -> None:
    from hls_lpdaac_reconciliation.request.index import handler

    event = make_sqs_event(
        json.dumps(make_s3_event(bucket="bkt", key="reports/HLS+report%3D1.rpt"))
    )

    subscribe(sns_topic, sqs_queue)
    handler(event, None, topic_arn=sns_topic.arn)

    assert published_uris(sns_topic, sqs_queue) == ["s3://bkt/reports/HLS report=1.rpt"]


def test_request_reports_partial_failure(sns_topic: Topic, sqs_queue: Queue) -> None:
    from hls_lpdaac_reconciliation.request.index import handler

    event = make_sqs_event(
        json.dumps(make_s3_event(bucket="bkt", key="reports/a.rpt")),
        "not json",
    )

    subscribe(sns_topic, sqs_queue)
    result = handler(event, None, topic_arn=sns_topic.arn)

    assert result == {"batchItemFailures": [{"itemIdentifier": "msg-1"}]}
    assert published_uris(sns_topic, sqs_queue) == ["s3://bkt/reports/a.rpt"]
