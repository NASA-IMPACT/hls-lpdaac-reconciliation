from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal, Mapping, Sequence, TypeVar

K = TypeVar("K")
V = TypeVar("V")
W = TypeVar("W")


if TYPE_CHECKING:
    from hls_lpdaac_reconciliation.response.index import Status

GRANULE_ID_PATTERN = re.compile(r"^(?P<granule_id>.+\.v\d(?:\.\d)*)")

# Report statuses of files whose granules need a retrigger.  Other statuses (e.g.
# "running", "queued") are granules that LP DAAC is still ingesting.
RETRIGGER_STATUSES = frozenset({"missing", "failed", "cksum_err"})


def report_location(message: str) -> tuple[str, str] | None:
    """Extract AWS S3 bucket and key of reconciliation report from SNS message.

    Expect message to be a JSON object with a `status` field.  When `status` is
    `"Ok"`, there are no discrepancies, and there is no report to read.  When
    `status` is `"discrepancies"`, the `reconciliation_bucket` and `output_report`
    fields give the S3 bucket and key of the report.

    Returns
    -------
    (bucket_name, key)
        tuple indicating AWS S3 location of reconciliation report, or `None` when
        there are no discrepancies

    Raises
    ------
    ValueError
        if the status is neither `"Ok"` nor `"discrepancies"`
    """

    body = json.loads(message)

    match status := body.get("status"):
        case "Ok":
            return None
        case "discrepancies":
            return body["reconciliation_bucket"], body["output_report"]
        case _:
            raise ValueError(f"Unknown reconciliation status: {status!r}")


def group_granule_ids(
    report: Sequence[
        Mapping[
            # collection_id -> {"report": files}
            str,
            # {"report": {filename: {"granuleId": ..., "status": ...}}}, or
            # {"exception": message} when reconciliation failed
            Mapping[Literal["report", "exception"], Any],
        ]
    ],
) -> Mapping[str, tuple[int, Sequence[str]]]:
    """Group unique granule IDs by collection from a report.

    A report must be structured like so (keys within the structure other than those
    shown here are ignored):

        [
            {
                "<SHORT_NAME>___<VERSION>": {
                    "report": {
                        "<FILENAME>": {
                            "granuleId": "<GRANULE_ID>",
                            "status": "<STATUS>"
                        },
                        ...
                    }
                }
            },
            ...
        ]

    where:

    - `<SHORT_NAME>`: short name of a collection (e.g., `HLSS30`) as named in the CMR
    - `<VERSION>`: version of the collection (e.g., `2.0`)
    - `<FILENAME>`: base filename of a file within a granule
    - `<GRANULE_ID>`: ID of the granule that contains the file
    - `<STATUS>`: reconciliation status of the file (e.g., `missing`, `failed`,
      `running`)

    A collection whose reconciliation failed has an `"exception"` field (a string
    describing the failure) in place of `"report"`.

    Assumes `<SHORT_NAME>___<VERSION>` values are unique across all items within the
    report sequence, and the separator is a sequence of 3 underscores (`_`), as per
    Cumulus convention.

    Considers only files with a status in `RETRIGGER_STATUSES`.  Returns the count
    of those files and their unique `<GRANULE_ID>` values (as a sorted tuple),
    grouped by unique collection ID:

        {
            "<SHORT_NAME>___<VERSION>": (<FILE COUNT>, ("<GRANULE_ID>", ...)),
            ...
        }
    """
    for collection_report in report:
        for collection_id, collection_info in collection_report.items():
            if (exception := collection_info.get("exception")) is not None:
                raise ValueError(
                    f"Reconciliation of {collection_id} failed: {exception}"
                )

    def retrigger_filenames(files: Mapping[str, Mapping[str, Any]]) -> list[str]:
        return [
            filename
            for filename, info in files.items()
            if info.get("status") in RETRIGGER_STATUSES
        ]

    return {
        collection_id: (
            len(filenames := retrigger_filenames(collection_info["report"])),
            tuple(sorted({granule_id_for_file(filename) for filename in filenames})),
        )
        for collection_report in report
        for collection_id, collection_info in collection_report.items()
    }


def granule_id_for_file(filename: str) -> str:
    """Determine the granule ID for a file."""
    # Example: HLS.S30.T15XWH.2024237T194859.v2.0_stac.json
    # Match everything through to the version number vX[.Y[...]] (e.g., v2.0),
    # ignoring all characters following the version number.
    if not (m := re.match(GRANULE_ID_PATTERN, filename)):
        raise ValueError(f"Unable to determine granule ID for file {filename!r}")

    return m["granule_id"]


def notification_trigger_key(granule_id: str) -> str:
    """Returns the key for the S3 notification trigger object for a granule."""
    # Example: HLS.S30.T15XWH.2024237T194859.v2.0
    # 'HLS', 'S30', 'T15XWH', '2024237T194859', ['v2', '0']
    prefix, instrument, _tile_id, datetime, *_version = granule_id.split(".")
    # Prefix is either HLS or HLS-VI
    _hls, *vi = prefix.split("-")
    date, _time = datetime.split("T")

    return (
        f"{instrument}{'_VI' if vi else ''}/data/{date}/{granule_id}/{granule_id}.json"
    )


def twin_notification_trigger_key(granule_id: str) -> str:
    """Returns the key for the S3 notification trigger object of a granule's twin.

    A twin manifest, when present, supersedes the granule's regular manifest, so
    it is the one that must be delivered.
    """
    directory, _, filename = notification_trigger_key(granule_id).rpartition("/")

    return f"{directory}/twin/{filename}"


def summarize_report(
    processed_report: Mapping[str, Mapping[Status, Sequence[str]]],
) -> Mapping[str, Mapping[Status, int]]:
    """Summarize granule counts per status and collection.

    Since it is possible for an input report to be very large (due to a large
    number of missing granules), we want to avoid logging such potentially large
    output.  Therefore, we want to summarize the results by providing granule
    counts rather than lists of granule IDs.

    We map an input like this:

    ```plain
    "<SHORT_NAME>___<VERSION>": {
        <Status.MISSING: 'missing'>: ["<GRANULE_ID_1>", ..., "<GRANULE_ID_N>"],
        ...
    },
    ```

    to a summary like this:

    ```plain
    "<SHORT_NAME>___<VERSION>": {
        <Status.MISSING: 'missing'>: 12345,
        ...
    },
    ```
    """
    return map_values(
        processed_report,
        lambda granule_ids_by_status: map_values(granule_ids_by_status, len),
    )


def map_values(mapping: Mapping[K, V], f: Callable[[V], W]) -> Mapping[K, W]:
    """Map the values of a mapping using a function.

    Parameters
    ----------
    mapping
        A mapping where values will be transformed.
    f
        Unary function to use for transforming a value from `mapping` to a new
        value.

    Returns
    -------
    Mapping[K, W]
        A new mapping with the same keys as `mapping`, but with values produced
        by passing values from `mapping` through the function `f`.
    """
    return {k: f(v) for k, v in mapping.items()}
