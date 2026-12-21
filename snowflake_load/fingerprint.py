"""
A fingerprint of the identifying columns of a Bronze table: how many rows, and sums of a checksum of the
event ids, of the tenant ids and of the whole seconds of the event times (locations: of the tenant ids and
of the ids).

The converter computes the expected fingerprint from the RAW CSV strings of the rows it writes, before any
conversion, so a column that was converted wrongly shows up when the driver reads the same fingerprint back
from ClickHouse. The time seconds are parsed here on their own, not with the converter's timestamp code,
so a bug in that code is not checked against itself.

A fingerprint holds counts and sums only, never a row value.

Why sums of CRC32:
  * A sum does not depend on row order, so it does not matter in which order the variant files were read
    or ClickHouse returns the rows.
  * Sums add. The fingerprint of a table is the sum of the fingerprints of the variant files that feed it,
    and the gain of a load is `after - before`, so a table that already held rows can still be checked
    (the rows already there cancel out).
  * CRC32 is cheap in ClickHouse (one pass, three columns) and exact in Python (zlib.crc32 of the UTF-8
    bytes gives the same number; the tests check non-ASCII, empty and NUL-containing strings).

What it proves: the loaded table holds the same number of rows, and the same event ids, tenant ids and event
times (to the second), as the files that were written.
What it does not prove: that any other column (names, JSON, the other timestamps) was converted correctly;
that rows were not paired with the wrong columns (the checksums are per column); and, because a sum of
checksums can in principle collide, it is strong evidence, not proof. Milliseconds are not compared: only
whole seconds are, which keeps the Python and ClickHouse sides trivially in agreement.
"""

import datetime
import re
import zlib

EVENT_KIND, LOCATIONS_KIND = "event", "locations"

# component key -> the words the driver's message uses for it
LABELS = {
    "count": "row count",
    "event_id_crc_sum": "event ids",
    "tenant_crc_sum": "tenant ids",
    "id_crc_sum": "location ids",
    "seconds_sum": "times",
    "seconds_min": "earliest time",
    "seconds_max": "latest time",
}
EVENT_KEYS = ("count", "event_id_crc_sum", "tenant_crc_sum", "seconds_sum", "seconds_min", "seconds_max")
LOCATIONS_KEYS = ("count", "tenant_crc_sum", "id_crc_sum")
# The earliest and latest time cannot be taken from a difference of before and after (a minimum is not
# additive), so they are compared only when the table was empty before the load.
EXTREMES = ("seconds_min", "seconds_max")

_ISO_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z?$")
_EPOCH = datetime.datetime(1970, 1, 1)
_ONE_SECOND = datetime.timedelta(seconds=1)


def crc32_of(text: str) -> int:
    return zlib.crc32(text.encode("utf-8"))


def whole_seconds(text: str) -> int:
    """Seconds since the epoch of 'YYYY-MM-DD[T ]HH:MM:SS[.f]' read as UTC, the fraction dropped
    (rounded down, also before 1970). Raises ValueError on anything else."""
    if not _ISO_TIMESTAMP.match(text):
        raise ValueError("not an ISO timestamp")
    return (datetime.datetime.fromisoformat(text[:10] + "T" + text[11:19]) - _EPOCH) // _ONE_SECOND


class Fingerprint:
    """The count and sums of one table (or one converted file). `values` maps each key of the kind to a number;
    the earliest and latest time are None while no event row has been added."""

    def __init__(self, kind=EVENT_KIND):
        if kind not in (EVENT_KIND, LOCATIONS_KIND):
            raise ValueError(f"unknown fingerprint kind {kind!r}")
        self.kind = kind
        self.values = {key: 0 for key in self.keys()}
        if kind == EVENT_KIND:
            self.values["seconds_min"] = self.values["seconds_max"] = None

    def keys(self):
        return EVENT_KEYS if self.kind == EVENT_KIND else LOCATIONS_KEYS

    def add_event(self, event_id: str, tenant_id: str, occurred_at: str) -> None:
        """Count one event row, from the raw CSV strings. Raises ValueError if `occurred_at` is not a timestamp."""
        seconds = whole_seconds(occurred_at)
        values = self.values
        values["count"] += 1
        values["event_id_crc_sum"] += crc32_of(event_id)
        values["tenant_crc_sum"] += crc32_of(tenant_id)
        values["seconds_sum"] += seconds
        values["seconds_min"] = seconds if values["seconds_min"] is None else min(values["seconds_min"], seconds)
        values["seconds_max"] = seconds if values["seconds_max"] is None else max(values["seconds_max"], seconds)

    def add_location(self, tenant_id: str, location_id: str) -> None:
        values = self.values
        values["count"] += 1
        values["tenant_crc_sum"] += crc32_of(tenant_id)
        values["id_crc_sum"] += crc32_of(location_id)

    def as_dict(self) -> dict:
        return {"kind": self.kind, **self.values}

    @classmethod
    def from_dict(cls, data: dict) -> "Fingerprint":
        """The fingerprint written by as_dict. Raises KeyError for a missing kind and ValueError for a missing key."""
        fingerprint = cls(data["kind"])
        missing = [key for key in fingerprint.keys() if key not in data]
        if missing:
            raise ValueError(f"fingerprint lacks {missing}")
        fingerprint.values = {key: data[key] for key in fingerprint.keys()}
        return fingerprint

    def plus(self, other: "Fingerprint") -> "Fingerprint":
        """The fingerprint of the rows of both (the variant files that feed one table)."""
        if self.kind != other.kind:
            raise ValueError("cannot add fingerprints of different kinds")
        total = Fingerprint(self.kind)
        for key in self.keys():
            left, right = self.values[key], other.values[key]
            if key == "seconds_min":
                total.values[key] = right if left is None else left if right is None else min(left, right)
            elif key == "seconds_max":
                total.values[key] = right if left is None else left if right is None else max(left, right)
            else:
                total.values[key] = left + right
        return total


def sum_of(fingerprints) -> "Fingerprint":
    fingerprints = list(fingerprints)
    total = Fingerprint(fingerprints[0].kind)
    for fingerprint in fingerprints:
        total = total.plus(fingerprint)
    return total


# ClickHouse side. The same columns, summed so that nothing overflows: CRC32 returns UInt32 and sum() of a
# UInt32 is UInt64 (2^32 * 10^8 rows is far below 2^64); the seconds are whole seconds, not the Int64
# milliseconds, so the sum stays small. floor, not intDiv: intDiv truncates toward zero, which would round a
# time before 1970 the other way from whole_seconds above.
_SECONDS = "toInt64(floor(metadata_occurredAt / 1000))"
EVENT_QUERY = ("SELECT count(), sum(CRC32(metadata_eventId)), sum(CRC32(metadata_tenantId)), "
               f"sum({_SECONDS}), min({_SECONDS}), max({_SECONDS}) FROM patient_secure.{{table}}{{where}}")
LOCATIONS_QUERY = "SELECT count(), sum(CRC32(tenant_id)), sum(CRC32(id)) FROM patient_secure.{table}"
LOCATIONS_TABLE = "locations"


def kind_of_table(table: str) -> str:
    return LOCATIONS_KIND if table == LOCATIONS_TABLE else EVENT_KIND


def query_for(table: str, upto_ms=None) -> str:
    """The aggregate query for `table`. The table name is only ever a Bronze table the driver selected.
    With `upto_ms` (an int, epoch milliseconds) an event table is read only up to that event time, inclusive,
    so rows that arrive later (a live sink writing during a load) are not part of the answer. locations has no
    event time and is never bounded."""
    if table == LOCATIONS_TABLE:
        return LOCATIONS_QUERY.format(table=table)
    where = ""
    if upto_ms is not None:
        where = f" WHERE metadata_occurredAt <= {int(upto_ms)}"
    return EVENT_QUERY.format(table=table, where=where)


def upper_bound_ms(expected: Fingerprint):
    """The last millisecond of the newest whole second among the rows the converter wrote, or None when it
    wrote no event row (and for locations). Counting a table only up to here leaves out events that are newer
    than every converted row."""
    latest = expected.values.get("seconds_max")
    if latest is None:
        return None
    return (latest + 1) * 1000 - 1


def parse_clickhouse_row(table: str, text: str) -> Fingerprint:
    """The fingerprint from the one TSV line that query_for(table) returns. An empty table gives zeros, which
    read as 'no earliest or latest time' (ClickHouse answers 0 for min() and max() of no rows, which must
    not be mistaken for 1970-01-01)."""
    fields = text.strip().split("\t")
    kind = kind_of_table(table)
    fingerprint = Fingerprint(kind)
    keys = fingerprint.keys()
    if len(fields) != len(keys):
        raise ValueError(f"expected {len(keys)} fields, got {len(fields)}")
    try:
        numbers = [int(field) for field in fields]
    except ValueError:
        raise ValueError("a field is not an integer") from None
    fingerprint.values = dict(zip(keys, numbers))
    if kind == EVENT_KIND and fingerprint.values["count"] == 0:
        fingerprint.values["seconds_min"] = fingerprint.values["seconds_max"] = None
    return fingerprint


def differences(expected: Fingerprint, before: Fingerprint, after: Fingerprint) -> list:
    """The components (keys) where the table's gain, after minus before, is not the expected fingerprint.
    The earliest and latest time are compared only when the table was empty before the load; with rows
    already there they cannot be separated from the loaded ones."""
    wrong = []
    was_empty = before.values["count"] == 0
    for key in expected.keys():
        if key in EXTREMES:
            if was_empty and after.values[key] != expected.values[key]:
                wrong.append(key)
        elif after.values[key] - before.values[key] != expected.values[key]:
            wrong.append(key)
    return wrong
