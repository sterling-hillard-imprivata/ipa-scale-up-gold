"""
A fingerprint of the identifying columns of a Bronze table: how many rows, and sums of a checksum of the
event ids, of the tenant ids and of the whole seconds of the event times (locations: of the tenant ids and
of the ids).

The converter computes the expected fingerprint from the RAW CSV strings of the rows it writes, before any
conversion, so a column that was converted wrongly shows up when the driver reads the same fingerprint back
from ClickHouse. The time seconds are parsed here on their own, not with the converter's timestamp code,
so a bug in that code is not checked against itself.

A fingerprint holds counts and sums only, never a row value.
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
# min and max cannot be taken from a difference of before and after
EXTREMES = ("seconds_min", "seconds_max")

_ISO = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z?$")
_EPOCH = datetime.datetime(1970, 1, 1)
_SECOND = datetime.timedelta(seconds=1)


def crc(text: str) -> int:
    return zlib.crc32(text.encode("utf-8"))


def whole_seconds(text: str) -> int:
    """Seconds since the epoch of 'YYYY-MM-DD[T ]HH:MM:SS[.f]' read as UTC, the fraction dropped
    (rounded down). Raises ValueError on anything else."""
    if not _ISO.match(text):
        raise ValueError("not an ISO timestamp")
    return (datetime.datetime.fromisoformat(text[:10] + "T" + text[11:19]) - _EPOCH) // _SECOND


class Fingerprint:
    def __init__(self, kind=EVENT_KIND):
        if kind not in (EVENT_KIND, LOCATIONS_KIND):
            raise ValueError(f"unknown fingerprint kind {kind!r}")
        self.kind = kind
        self.values = {k: 0 for k in self.keys()}
        if kind == EVENT_KIND:
            self.values["seconds_min"] = self.values["seconds_max"] = None

    def keys(self):
        return EVENT_KEYS if self.kind == EVENT_KIND else LOCATIONS_KEYS

    def add_event(self, event_id: str, tenant_id: str, occurred_at: str) -> None:
        seconds = whole_seconds(occurred_at)
        v = self.values
        v["count"] += 1
        v["event_id_crc_sum"] += crc(event_id)
        v["tenant_crc_sum"] += crc(tenant_id)
        v["seconds_sum"] += seconds
        v["seconds_min"] = seconds if v["seconds_min"] is None else min(v["seconds_min"], seconds)
        v["seconds_max"] = seconds if v["seconds_max"] is None else max(v["seconds_max"], seconds)

    def add_location(self, tenant_id: str, location_id: str) -> None:
        v = self.values
        v["count"] += 1
        v["tenant_crc_sum"] += crc(tenant_id)
        v["id_crc_sum"] += crc(location_id)

    def as_dict(self) -> dict:
        return {"kind": self.kind, **self.values}

    @classmethod
    def from_dict(cls, data: dict) -> "Fingerprint":
        fp = cls(data["kind"])
        missing = [k for k in fp.keys() if k not in data]
        if missing:
            raise ValueError(f"fingerprint lacks {missing}")
        fp.values = {k: data[k] for k in fp.keys()}
        return fp

    def plus(self, other: "Fingerprint") -> "Fingerprint":
        """The fingerprint of the rows of both (the variant files that feed one table)."""
        if self.kind != other.kind:
            raise ValueError("cannot add fingerprints of different kinds")
        total = Fingerprint(self.kind)
        for k in self.keys():
            a, b = self.values[k], other.values[k]
            if k == "seconds_min":
                total.values[k] = b if a is None else a if b is None else min(a, b)
            elif k == "seconds_max":
                total.values[k] = b if a is None else a if b is None else max(a, b)
            else:
                total.values[k] = a + b
        return total


def sum_of(fingerprints) -> "Fingerprint":
    fingerprints = list(fingerprints)
    total = Fingerprint(fingerprints[0].kind)
    for fp in fingerprints:
        total = total.plus(fp)
    return total


# ClickHouse side. The same columns, summed so that nothing overflows: CRC32 is UInt32 and sum() of it is
# UInt64 (2^32 * 10^8 rows is far below 2^64); the seconds are whole seconds, not the Int64 milliseconds.
# floor, not intDiv: intDiv truncates toward zero, which would round a time before 1970 the other way.
_SECONDS = "toInt64(floor(metadata_occurredAt / 1000))"
EVENT_QUERY = ("SELECT count(), sum(CRC32(metadata_eventId)), sum(CRC32(metadata_tenantId)), "
               f"sum({_SECONDS}), min({_SECONDS}), max({_SECONDS}) FROM patient_secure.{{table}}")
LOCATIONS_QUERY = "SELECT count(), sum(CRC32(tenant_id)), sum(CRC32(id)) FROM patient_secure.{table}"


def kind_of_table(table: str) -> str:
    return LOCATIONS_KIND if table == "locations" else EVENT_KIND


def query_for(table: str) -> str:
    return (LOCATIONS_QUERY if table == "locations" else EVENT_QUERY).format(table=table)


def parse_clickhouse_row(table: str, text: str) -> Fingerprint:
    """The fingerprint from the one TSV line that query_for(table) returns. An empty table gives zeros,
    which read as 'no earliest or latest time'."""
    fields = text.strip().split("\t")
    kind = kind_of_table(table)
    fp = Fingerprint(kind)
    keys = fp.keys()
    if len(fields) != len(keys):
        raise ValueError(f"expected {len(keys)} fields, got {len(fields)}")
    try:
        numbers = [int(f) for f in fields]
    except ValueError:
        raise ValueError("a field is not an integer") from None
    fp.values = dict(zip(keys, numbers))
    if kind == EVENT_KIND and fp.values["count"] == 0:
        fp.values["seconds_min"] = fp.values["seconds_max"] = None
    return fp


def differences(expected: Fingerprint, before: Fingerprint, after: Fingerprint) -> list:
    """The components (keys) where the table's gain, after minus before, is not the expected fingerprint.
    The earliest and latest time are compared only when the table was empty before the load; with rows
    already there they cannot be separated from the loaded ones."""
    wrong = []
    was_empty = before.values["count"] == 0
    for k in expected.keys():
        if k in EXTREMES:
            if was_empty and after.values[k] != expected.values[k]:
                wrong.append(k)
        elif after.values[k] - before.values[k] != expected.values[k]:
            wrong.append(k)
    return wrong
