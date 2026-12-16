# pyright: reportTypedDictNotRequiredAccess=false
from __future__ import annotations

import csv
import datetime as dt
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path

TYPE_CHECKING = False

if TYPE_CHECKING:  # pragma: no cover
    from mypy_boto3_athena.type_defs import RowTypeDef

REPORT_FIELD_NAMES: Sequence[str] = (
    "short_name",
    "version",
    "granule_id",
    "filename",
    "size",
    "last_modified",
    "checksum",
)


# Collection short names in LP DAAC's Cumulus that differ from "HLS" + product.
COLLECTION_SHORT_NAMES: Mapping[str, str] = {"M30": "HLSM30_VI"}


def collection_short_name(product: str) -> str:
    """Collection short name of a product (S3 key prefix).

    Examples
    --------
    >>> collection_short_name("L30_VI")
    'HLSL30_VI'
    >>> collection_short_name("M30")
    'HLSM30_VI'
    """
    return COLLECTION_SHORT_NAMES.get(product, f"HLS{product}")


def product_for_short_name(short_name: str) -> str:
    """Product (S3 key prefix) of a collection short name.

    Examples
    --------
    >>> product_for_short_name("HLSL30_VI")
    'L30_VI'
    >>> product_for_short_name("HLSM30_VI")
    'M30'
    """
    products = {name: product for product, name in COLLECTION_SHORT_NAMES.items()}

    return products.get(short_name, short_name.removeprefix("HLS"))


def short_name_sql() -> str:
    """Athena SQL expression for the collection short name of an S3 `key` column."""
    product = "regexp_extract(key, '^[^/]+')"
    whens = "".join(
        f"\n    WHEN '{product_}' THEN '{name}'"
        for product_, name in COLLECTION_SHORT_NAMES.items()
    )

    return f"CASE {product}{whens}\n    ELSE concat('HLS', {product})\nEND"


def product_key_pattern(product_prefixes: Sequence[str]) -> str:
    """Regex matching S3 keys of reportable files for the given product prefixes.

    A reportable file has a version (`.v<digit>`) in its basename, from which the
    report derives the file's granule ID.

    Examples
    --------
    >>> import re
    >>> pattern = product_key_pattern(["L30", "M30"])
    >>> bool(re.match(pattern, "M30/data/2026334/g/g.v2.0.B01.tif"))
    True
    >>> bool(re.match(pattern, "S30/data/2026334/g/g.v2.0.B01.tif"))
    False
    """
    return (
        rf"^({'|'.join(product_prefixes)})/data/.*/"
        r"[^/]*\.v[0-9][^/]*(tif|jpg|xml|stac\.json)$"
    )


def parse_date(date_str: str) -> dt.date:
    """Parse string formatted as an ISO date or as year+doy (%Y%j) into a date.

    Examples
    --------
    >>> parse_date("2025-07-29")
    datetime.date(2025, 7, 29)
    >>> parse_date("2025161")
    datetime.date(2025, 6, 10)
    """

    try:
        return dt.datetime.fromisoformat(date_str).date()
    except ValueError:
        return dt.datetime.strptime(date_str, "%Y%j").date()


def row_values(row: RowTypeDef) -> Sequence[str]:
    """Extract varchar values from a row.

    Examples
    --------
    >>> row = {"Data": [{"VarCharValue": "val00"}, {"VarCharValue": "val01"}]}
    >>> row_values(row)
    ('val00', 'val01')
    """
    return tuple(datum["VarCharValue"] for datum in row["Data"])


def as_records(rows: Iterable[RowTypeDef]) -> Iterator[dict[str, str]]:
    """Convert "raw" rows into "records" (dicts).

    Assumes the values in the first row are the column names, and uses these
    column names as the keys of each "record" produced by the returned iterator.
    The column names are assumed to be in the same order as the corresponding
    values in each row, such that the nth name is associated with the nth value
    of each row.

    Examples
    --------
    >>> rows = [{"Data": [{"VarCharValue": "col0"}, {"VarCharValue": "col1"}]},
    ...         {"Data": [{"VarCharValue": "val00"}, {"VarCharValue": "val01"}]},
    ...         {"Data": [{"VarCharValue": "val10"}, {"VarCharValue": "val11"}]}]
    >>> list(as_records(rows))
    [{'col0': 'val00', 'col1': 'val01'},
     {'col0': 'val10', 'col1': 'val11'}]
    """

    irows = iter(rows)
    header = row_values(next(irows))

    return map(lambda row: dict(zip(header, row_values(row))), irows)


def to_csv(path: Path, records: Iterable[dict[str, str]]) -> int:
    """Write query result records to a CSV file.

    Returns
    -------
    int
        number of rows written to disk
    """

    from functools import reduce
    from itertools import batched

    def reducer(nrows: int, batch: Sequence[dict[str, str]]) -> int:
        writer.writerows(batch)
        return nrows + len(batch)

    # Use newline="", per guidance at https://docs.python.org/3/library/csv.html#id4
    with path.open("w", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=REPORT_FIELD_NAMES)
        nrows = reduce(reducer, batched(records, 10_000), 0)

    return nrows
