from __future__ import annotations

import json
from unittest.mock import patch

import pytest
from aws_lambda_typing.events import SNSEvent
from mypy_boto3_s3.service_resource import Bucket, Object

from hls_lpdaac_reconciliation.response import (
    notification_trigger_key,
    twin_notification_trigger_key,
)
from .conftest import make_json_message, make_sns_event


@pytest.mark.vcr()
def test_lpdaac_forward_handler(
    sns_event_discrepancies: SNSEvent,
    s3_bucket: Bucket,
    s3_trigger_object: Object,
) -> None:
    # Import here (rather than at top level) to ensure AWS mocks are established.
    # See http://docs.getmoto.org/en/latest/docs/getting_started.html#what-about-those-pesky-imports
    from hls_lpdaac_reconciliation.response.index import handler, Status

    results = handler(sns_event_discrepancies, None, hls_forward_bucket=s3_bucket.name)

    assert results == {
        "HLSL30___2.0": {},
        "HLSS30___2.0": {
            # "trigger" file exists in forward bucket (as written for
            # the s3_trigger_object test fixture)
            Status.TRIGGERED: 1,
            # "trigger" files do NOT exist in forward bucket
            Status.MISSING: 2,
        },
    }


@pytest.mark.vcr()
def test_lpdaac_historical_handler(
    sns_event_discrepancies_historical: SNSEvent,
    s3_bucket: Bucket,
    s3_trigger_object: Object,
) -> None:
    # Import here (rather than at top level) to ensure AWS mocks are established.
    # See http://docs.getmoto.org/en/latest/docs/getting_started.html#what-about-those-pesky-imports
    from hls_lpdaac_reconciliation.response.index import handler, Status

    results = handler(
        sns_event_discrepancies_historical, None, hls_historical_bucket=s3_bucket.name
    )

    assert results == {
        "HLSL30___2.0": {},
        "HLSS30___2.0": {
            # "trigger" file exists in forward bucket (as written for the
            # s3_trigger_object test fixture)
            Status.TRIGGERED: 1,
            # "trigger" files do NOT exist in forward bucket
            Status.MISSING: 2,
        },
    }


def test_no_discrepancies(
    sns_event_no_discrepancies: SNSEvent,
    s3_bucket: Bucket,
) -> None:
    from hls_lpdaac_reconciliation.response.index import handler

    # handler should return immediately with an empty object since the message's
    # status is "Ok"
    assert {} == handler(
        sns_event_no_discrepancies, None, hls_forward_bucket=s3_bucket.name
    )


def test_unknown_status_raises(s3_report_bucket: Bucket, s3_bucket: Bucket) -> None:
    from hls_lpdaac_reconciliation.response.index import handler

    event = make_sns_event(
        subject="Rec-Report HLS cnsld-cumulus-prod4 HLS_reconcile_2024239_2.0.rpt",
        message=make_json_message(
            bucket=s3_report_bucket.name, key="reports/x.json", status="bogus"
        ),
    )

    with pytest.raises(ValueError, match="'bogus'"):
        handler(event, None, hls_forward_bucket=s3_bucket.name)


def test_unparseable_message_is_logged(
    s3_bucket: Bucket, capsys: pytest.CaptureFixture[str]
) -> None:
    from hls_lpdaac_reconciliation.response.index import handler

    event = make_sns_event(subject="Rec-Report HLS", message="Not JSON at all")

    with pytest.raises(ValueError):
        handler(event, None, hls_forward_bucket=s3_bucket.name)

    assert "Not JSON at all" in capsys.readouterr().out


def test_report_with_exception_raises(
    s3_report_bucket: Bucket, s3_bucket: Bucket
) -> None:
    from hls_lpdaac_reconciliation.response.index import handler

    report = [
        {"HLSM30___2.0": {"sent": 1, "exception": "granule_id not found in input"}}
    ]
    key = "reports/HLS_reconcile_2026347_M30_2.0.json"
    s3_report_bucket.put_object(Key=key, Body=json.dumps(report).encode())
    event = make_sns_event(
        subject="Rec-Report HLS cnsld-cumulus-prod4 HLS_reconcile_2026347_M30_2.0.rpt",
        message=make_json_message(bucket=s3_report_bucket.name, key=key),
    )

    with pytest.raises(ValueError, match="HLSM30___2.0.*granule_id not found in input"):
        handler(event, None, hls_forward_bucket=s3_bucket.name)


GRANULE_ID = "HLS.S30.T07KFS.2026334T193849.v2.0"


def _touched_keys(s3_bucket: Bucket, granule_id: str) -> list[str]:
    # index creates its S3 client at import, so import it only once mocked
    from hls_lpdaac_reconciliation.response import index

    with patch.object(
        index.s3_client, "copy_object", wraps=index.s3_client.copy_object
    ) as copy_object:
        status = index.process_granule(
            granule_id=granule_id, data_bucket_name=s3_bucket.name
        )

    assert status == (
        index.Status.TRIGGERED if copy_object.call_count else index.Status.MISSING
    )
    return [call.kwargs["Key"] for call in copy_object.call_args_list]


def test_process_granule_touches_twin_when_both_exist(s3_bucket: Bucket) -> None:
    s3_bucket.put_object(Key=notification_trigger_key(GRANULE_ID), Body=b"{}")
    s3_bucket.put_object(Key=twin_notification_trigger_key(GRANULE_ID), Body=b"{}")

    assert _touched_keys(s3_bucket, GRANULE_ID) == [
        twin_notification_trigger_key(GRANULE_ID)
    ]


def test_process_granule_touches_plain_without_twin(s3_bucket: Bucket) -> None:
    s3_bucket.put_object(Key=notification_trigger_key(GRANULE_ID), Body=b"{}")

    assert _touched_keys(s3_bucket, GRANULE_ID) == [
        notification_trigger_key(GRANULE_ID)
    ]


def test_process_granule_missing_without_either(s3_bucket: Bucket) -> None:
    assert _touched_keys(s3_bucket, GRANULE_ID) == []


M30_GRANULE_ID = "HLS.M30.T07KFS.2026334T193849.v2.0"


def test_process_granule_touches_m30(s3_bucket: Bucket) -> None:
    s3_bucket.put_object(Key=notification_trigger_key(M30_GRANULE_ID), Body=b"{}")
    assert _touched_keys(s3_bucket, M30_GRANULE_ID) == [
        notification_trigger_key(M30_GRANULE_ID)
    ]
