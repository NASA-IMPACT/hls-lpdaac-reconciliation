from typing import Any

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template
from stack import HlsLpdaacReconciliationStack, parse_paused


def make_template(**kwargs: Any) -> Template:
    stack = HlsLpdaacReconciliationStack(
        cdk.App(),
        "test-lpdaac-reconciliation",
        hls_inventory_reports_id="inventory-id",
        hls_inventory_reports_bucket="inventory-bucket",
        hls_forward_bucket="forward-bucket",
        hls_historical_bucket="historical-bucket",
        lpdaac_request_topic_arn="arn:aws:sns:us-west-2:123456789012:request",
        lpdaac_response_topic_arn="arn:aws:sns:us-west-2:123456789012:response",
        lpdaac_reconciliation_reports_bucket="reports-bucket",
        **{"notification_email_address": "nobody@example.com", **kwargs},
    )

    return Template.from_stack(stack)


@pytest.mark.parametrize("paused", [False, True])
def test_request_event_source_enabled(paused: bool) -> None:
    make_template(paused=paused).has_resource_properties(
        "AWS::Lambda::EventSourceMapping",
        {
            "Enabled": not paused,
            "BatchSize": 10,
            "FunctionResponseTypes": ["ReportBatchItemFailures"],
        },
    )


def test_request_event_source_enabled_by_default() -> None:
    make_template().has_resource_properties(
        "AWS::Lambda::EventSourceMapping", {"Enabled": True}
    )


def test_request_queue_has_dlq() -> None:
    make_template().has_resource_properties(
        "AWS::SQS::Queue",
        {
            "MessageRetentionPeriod": 1209600,
            "VisibilityTimeout": 360,
            "RedrivePolicy": Match.object_like({"maxReceiveCount": 3}),
        },
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("", False),
        ("false", False),
        ("0", False),
        ("No", False),
        ("true", True),
        ("TRUE", True),
        ("1", True),
        (" yes ", True),
    ],
)
def test_parse_paused(value: str, expected: bool) -> None:
    assert parse_paused(value) is expected


@pytest.mark.parametrize("value", ["on", "y", "paused"])
def test_parse_paused_rejects_unknown_value(value: str) -> None:
    with pytest.raises(ValueError, match="HLS_LPDAAC_PAUSED"):
        parse_paused(value)


def test_notification_email_subscription() -> None:
    make_template().resource_properties_count_is(
        "AWS::SNS::Subscription",
        {"Protocol": "email", "Endpoint": "nobody@example.com"},
        1,
    )


def test_notification_email_subscription_skipped_when_none() -> None:
    make_template(notification_email_address=None).resource_properties_count_is(
        "AWS::SNS::Subscription", {"Protocol": "email"}, 0
    )
