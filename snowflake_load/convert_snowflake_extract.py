#!/usr/bin/env python3
"""
Convert Snowflake event-level CSV extracts into Bronze-shaped .csv.gz files that load_clickhouse.py
can load into ClickHouse.

For each source CSV (snowflake_extract_mapping.json says which Bronze table, variant and column
prefix it belongs to) this writes <output-dir>/<bronze_table>__<Variant>.csv.gz: a header of Bronze
column names followed by the rows, serialized the way ClickHouse's CSV input parses each column's
type (bronze_schema.json, produced from the migrations by dump_bronze_schema.py). Columns with no
source are left out of the header, so ClickHouse fills their defaults.

    python3 convert_snowflake_extract.py --input-dir <dir of extracts> --output-dir <dir> [--jobs 4]
    python3 convert_snowflake_extract.py ... --limit-rows 2000        # a trial run
    python3 convert_snowflake_extract.py ... --exclude consent_saves  # leave a table out
    python3 convert_snowflake_extract.py ... --from '2026-11-01 00:00:00' --until '2026-11-17 09:00:00'
    python3 convert_snowflake_extract.py ... --cuts-file cuts.json   # {"activity_events": "2026-11-10 08:00:00.250"}

--from/--until keep the rows whose event time (OCCURRED_AT, UTC) is inside the window, both ends inclusive,
compared at millisecond precision. A cuts file gives, per Bronze table, an exclusive upper bound ("only rows
strictly before this time"); the load driver derives it from the rows ClickHouse already holds. Rows outside
are counted in the report (rows_outside_window) and not written; the window and cuts used are recorded in it.

A row whose ACTION_TYPE is another variant than its file's (configuration events routed into the patient
updates table, for example) cannot be loaded into any Bronze variant. It is skipped, counted in the report
(rows_other_variant, with a breakdown by action type and event name) and named in a WARNING after the
table, so the owner of the Snowflake table can be told. If more than 1% of a file's rows are skipped this
way the file fails instead (the extract looks wrong). A row with an empty ACTION_TYPE is always an error.

The extracts and the converted files hold real patient data. Keep both out of the repository (the
default output directory is outside it) and never print a value: every message below names columns
and shows a value only as a mask (letters a, digits 9).

Flow overview
-------------
main() -> _convert_all():
    1. load_config            reads snowflake_extract_mapping.json and bronze_schema.json
    2. select_tasks           which sources to convert (default-on tables, --include, --exclude, locations, --idv)
    3. _build_tasks           one task per source file; refuses a missing CSV; attaches the window and the cut
    4. _run_tasks             convert_file per task, in this process (--jobs 1) or in worker processes
    5. print_report           prints the table of counts and writes <output-dir>/conversion-report.json
convert_file(task), once per source file (this is where the rows are read and written):
    a. read the header, build the column plan (build_event_plan / build_locations_plan) from it
    b. convert_rows / convert_idv_rows: per row, apply the variant check, the configuration filter, the
       event-time window and the cut, add the raw event id, tenant id and event time to the fingerprint, serialize every column
    c. write to a temporary file and rename it over the final name only after the last row, so a failure
       never leaves a half-written file under a name the loader would pick up
The report entry of each file (counts, window, cut, fingerprint) is what the driver checks the load against.

Exit codes
----------
    0   every file converted; the report was written.
    1   ConversionError (a file, row or column that cannot be converted, a bad cuts file, a missing input
        CSV, a bad --from/--until): "ERROR: <message>" on stderr. No report is written and the files of
        the failed conversion are not complete; run again after fixing the cause.
    2   the command line was wrong (argparse), or --jobs/--limit-rows is below 1, or --input-dir is not a
        directory, or --output-dir is inside the repository. Nothing was read.

Exceptions
----------
    ConversionError   raised by every function here for a problem with the data or the files; its message
                      names the file, row number and column, never a value (at most a mask). main() turns
                      it into exit code 1. ValueError is used inside the serializers for a bad cell and is
                      always caught and re-raised as ConversionError with the file and column attached.
"""

import argparse
import csv
import datetime
import gzip
import json
import os
import re
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import Iterator, Optional

import fingerprint
import repo_guard


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
# The folder is one level inside the repository; output anywhere under the root is refused, not just here.
REPO_ROOT = repo_guard.REPO_ROOT
DEFAULT_OUTPUT_DIR = os.path.join(tempfile.gettempdir(), "snowflake-bronze-converted")
REPORT_FILE_NAME = "conversion-report.json"    # the driver reads it by this name

# ClickHouse's CSV reader takes this as NULL (the same spelling generate_data.py writes).
NULL = r"\N"

# Fields hold multi-line JSON, and a few are large.
CSV_FIELD_SIZE_LIMIT = 1 << 30
csv.field_size_limit(CSV_FIELD_SIZE_LIMIT)

MILLISECONDS_PER_SECOND = 1000
MILLISECONDS_PER_DAY = 86_400_000
GZIP_COMPRESSION_LEVEL = 3               # speed over size: the files are loaded once and deleted
PROGRESS_EVERY_ROWS = 1_000_000          # a long file prints a line to stderr this often
DEFAULT_MASK_LIMIT_CHARS = 40
MAX_HOUR, MAX_MINUTE, MAX_SECOND = 23, 59, 59    # a leap second (60) is not a valid event time here
# A file may skip rows of another variant (configuration events routed into a patient table, say), but not
# many: above this share of its rows the extract itself looks wrong and the conversion stops.
MAX_OTHER_VARIANT_PERCENT = 1
MAX_OTHER_VARIANT_LABELS = 20            # distinct (action type, event name) labels kept; the rest are pooled
MAX_LABEL_CHARS = 40
OTHER_LABELS = "(other labels)"

# Source columns the fingerprint reads, as Bronze names: they are mapped to source column names through
# the mapping's metadata_sources. The raw text is read before any conversion.
FINGERPRINT_EVENT_COLUMNS = ("metadata_eventId", "metadata_tenantId", "metadata_occurredAt")
EVENT_TIME_TARGET = "metadata_occurredAt"
IDV_STATUS_COLUMNS = ("INQUIRY_ID", "TEMPLATE_TYPE", "STATUS", "VERIFICATIONS", "COMPLETED_AT", "OCCURRED_AT",
                      "TENANT_ID", "VENDOR_ENVIRONMENT")

# Source columns whose cells are JSON text (Snowflake VARIANT exported as text).
JSON_SOURCE_COLUMNS = {"MATCH", "MATCHES", "IDENTIFIER", "IDENTIFIERS", "DEVICE_INFO", "ANALYSIS_RESULT",
                       "PATIENT_IDS", "DEMOGRAPHIC_TYPES", "METADATA", "LIVENESS_VALIDNESS", "VERIFICATIONS"}


class ConversionError(Exception):
    """A value or file that cannot be converted. The message never contains a data value."""


def mask(value, limit: int = DEFAULT_MASK_LIMIT_CHARS) -> str:
    """The shape of a value, safe to show: uuids as <uuid>, letters as a, digits as 9, runs collapsed."""
    shape = re.sub(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", "\0", str(value))
    shape = re.sub(r"[^\W\d_]", "a", shape)
    shape = re.sub(r"\d", "9", shape)
    return re.sub(r"a+", "a", re.sub(r"9+", "9", shape))[:limit].replace("\0", "<uuid>")


# ---------------------------------------------------------------------------
# Bronze types
# ---------------------------------------------------------------------------

class Type:
    """A parsed ClickHouse type. kind is the type name without Nullable; args holds the parameters:
    Array -> [element], Map -> [key, value], Tuple -> [(name, type), ...], DateTime64 -> [precision]."""

    def __init__(self, kind, args=(), nullable=False):
        self.kind, self.args, self.nullable = kind, list(args), nullable


def _split_top_level(text: str) -> list:
    """Split on commas that are not inside parentheses or quotes."""
    parts, depth, in_quote, start = [], 0, False, 0
    for position, char in enumerate(text):
        if char == "'":
            in_quote = not in_quote
        elif in_quote:
            continue
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "," and depth == 0:
            parts.append(text[start:position].strip())
            start = position + 1
    parts.append(text[start:].strip())
    return parts


def parse_type(text: str) -> Type:
    """The Type of a ClickHouse type name from bronze_schema.json. Raises ConversionError for a type this
    converter has no serializer for (the schema has changed: add one before converting)."""
    text = text.strip()
    if text.startswith("Nullable(") and text.endswith(")"):
        inner = parse_type(text[len("Nullable("):-1])
        inner.nullable = True
        return inner
    head, _, rest = text.partition("(")
    params = _split_top_level(rest[:-1]) if rest else []
    if head == "Array":
        return Type("Array", [parse_type(params[0])])
    if head == "Map":
        return Type("Map", [parse_type(param) for param in params])
    if head == "Tuple":
        elements = []
        for param in params:
            name, _, element_type = param.partition(" ")
            if not element_type:
                raise ConversionError(f"unnamed Tuple element in type {text!r}; converter needs named elements")
            elements.append((name, parse_type(element_type)))
        return Type("Tuple", elements)
    if head == "DateTime64":
        return Type("DateTime64", [int(params[0])])
    if head in ("String", "Int32", "Int64", "UInt32", "Float32", "Bool", "JSON") and not rest:
        return Type(head)
    raise ConversionError(f"unsupported Bronze column type {text!r}")


# ---------------------------------------------------------------------------
# Scalars: timestamps, integers, floats, booleans
# ---------------------------------------------------------------------------

_ISO_TIMESTAMP = re.compile(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?Z?$")
_INTEGER_TEXT = re.compile(r"-?\d+$")
_EPOCH_ORDINAL = datetime.date(1970, 1, 1).toordinal()
_epoch_ms_of_day_start = {}     # 'YYYY-MM-DD' -> epoch ms of 00:00:00 that day; extracts hold few distinct days


def _parse_iso(text: str):
    """(epoch milliseconds of the whole second, fraction digits) of 'YYYY-MM-DD[T ]HH:MM:SS[.f...]',
    read as UTC. Raises ValueError on anything else, including impossible dates."""
    match = _ISO_TIMESTAMP.match(text)
    if match is None:
        raise ValueError("not an ISO timestamp")
    year, month, day, hour, minute, second, fraction = match.groups()
    day_start_ms = _epoch_ms_of_day_start.get(text[:10])
    if day_start_ms is None:
        day_ordinal = datetime.date(int(year), int(month), int(day)).toordinal()
        day_start_ms = (day_ordinal - _EPOCH_ORDINAL) * MILLISECONDS_PER_DAY
        _epoch_ms_of_day_start[text[:10]] = day_start_ms
    if int(hour) > MAX_HOUR or int(minute) > MAX_MINUTE or int(second) > MAX_SECOND:
        raise ValueError("time of day out of range")
    seconds_into_day = (int(hour) * 60 + int(minute)) * 60 + int(second)
    return day_start_ms + seconds_into_day * MILLISECONDS_PER_SECOND, fraction or ""


def iso_to_epoch_ms(text: str) -> int:
    """Epoch milliseconds; digits below the millisecond are dropped (truncated, not rounded), which is how
    ClickHouse stores the same event time and how the window compares it."""
    whole_second_ms, fraction = _parse_iso(text)
    return whole_second_ms + int(fraction[:3].ljust(3, "0"))


_WINDOW_BOUND = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
_CUT_BOUND = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}")
_EPOCH = datetime.datetime(1970, 1, 1)


def parse_window_bound(text: str, label: str) -> int:
    """Epoch milliseconds of a whole-second UTC bound 'YYYY-MM-DD HH:MM:SS' (the form the exporter's --until
    takes). Raises ValueError, with a message that does not quote the text, for anything else."""
    if not _WINDOW_BOUND.fullmatch(text):
        raise ValueError(f"{label} must look like 'YYYY-MM-DD HH:MM:SS' (UTC)")
    try:
        datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise ValueError(f"{label} is not a real date and time") from None
    return iso_to_epoch_ms(text)


def parse_cut(text, label: str) -> int:
    """Epoch milliseconds of a cut 'YYYY-MM-DD HH:MM:SS.mmm' (UTC), exactly three fraction digits."""
    if not isinstance(text, str) or not _CUT_BOUND.fullmatch(text):
        raise ValueError(f"{label} must be a string like 'YYYY-MM-DD HH:MM:SS.mmm' (UTC)")
    try:
        datetime.datetime.strptime(text[:19], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise ValueError(f"{label} is not a real date and time") from None
    return iso_to_epoch_ms(text)


def format_ms(epoch_ms: int) -> str:
    """'YYYY-MM-DD HH:MM:SS.mmm' (UTC) for epoch milliseconds, the form a cuts file holds."""
    moment = _EPOCH + datetime.timedelta(milliseconds=epoch_ms)
    return f"{moment:%Y-%m-%d %H:%M:%S}.{epoch_ms % MILLISECONDS_PER_SECOND:03d}"


def iso_to_datetime64(text: str, precision: int) -> str:
    """'YYYY-MM-DD HH:MM:SS.fff...' with exactly `precision` fraction digits (cut or zero-padded)."""
    _parse_iso(text)
    base = f"{text[:10]} {text[11:19]}"
    return f"{base}.{text[20:].rstrip('Z')[:precision].ljust(precision, '0')}" if precision else base


def to_int(value) -> int:
    if isinstance(value, str) and _INTEGER_TEXT.match(value):
        return int(value)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise ValueError("not an integer")


def to_float(value) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError("not a number")
    try:
        number = float(value)
    except ValueError:
        raise ValueError("not a number") from None   # float()'s own message quotes the value
    if number != number or number in (float("inf"), float("-inf")):
        raise ValueError("not a finite number")
    return number


def to_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    raise ValueError("not a boolean")


def _is_timestamp_column(name: str) -> bool:
    """Int64 columns that hold epoch milliseconds: metadata_occurredAt and *Timestamp / *_timestamp.
    Other Int64 columns (the hl7 offset) are plain integers."""
    return name == EVENT_TIME_TARGET or name.lower().endswith("timestamp")


# ---------------------------------------------------------------------------
# Serializing a value by its Bronze type
# ---------------------------------------------------------------------------

def _quote(text: str) -> str:
    """A ClickHouse quoted string literal, as ClickHouse's CSV reader parses it inside an array,
    tuple or map: backslash escapes, not doubled quotes."""
    escaped = text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r") \
                  .replace("\t", "\\t").replace("\0", "\\0")
    return f"'{escaped}'"


def _scalar_text(column_type: Type, value, column: str) -> str:
    """The unquoted text of a scalar `value` (a str from a CSV cell, or a JSON value) of `column_type`."""
    kind = column_type.kind
    if kind == "String":
        if not isinstance(value, str):
            raise ValueError("expected a string")
        return value
    if kind in ("Int32", "Int64", "UInt32"):
        if kind == "Int64" and _is_timestamp_column(column):
            if not isinstance(value, str):
                raise ValueError("expected an ISO timestamp string")
            return str(iso_to_epoch_ms(value))
        number = to_int(value)
        if kind == "UInt32" and number < 0:
            raise ValueError("negative value for an unsigned column")
        return str(number)
    if kind == "Float32":
        return repr(to_float(value))
    if kind == "Bool":
        return "1" if to_bool(value) else "0"
    if kind == "DateTime64":
        if not isinstance(value, str):
            raise ValueError("expected an ISO timestamp string")
        return iso_to_datetime64(value, column_type.args[0])
    raise ValueError(f"{kind} is not a scalar type")


def _default_literal(column_type: Type) -> str:
    """ClickHouse's default for `column_type`, used for a tuple element that the JSON leaves out."""
    return {"String": "''", "Array": "[]", "Map": "{}"}.get(column_type.kind) or (
        "(" + ",".join(_default_literal(element) for _, element in column_type.args) + ")"
        if column_type.kind == "Tuple" else "0")


def _literal(column_type: Type, value, column: str, notes: dict) -> str:
    """`value` as a ClickHouse literal for use inside an Array, Tuple or Map. A missing tuple
    element becomes the type's default and is counted in `notes` under the column's name."""
    kind = column_type.kind
    if kind == "Array":
        if not isinstance(value, list):
            raise ValueError("expected a JSON array")
        return "[" + ",".join(_literal(column_type.args[0], item, column, notes) for item in value) + "]"
    if kind == "Tuple":
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        parts = []
        for name, element_type in column_type.args:
            item = value.get(name)
            if item is None:
                notes[column] = notes.get(column, 0) + 1
                parts.append(_default_literal(element_type))
            else:
                parts.append(_literal(element_type, item, column, notes))
        return "(" + ",".join(parts) + ")"
    if kind == "Map":
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        return "{" + ",".join(f"{_quote(key)}:{_quote(_map_value_text(item))}" for key, item in value.items()) + "}"
    text = _scalar_text(column_type, value, column)
    return _quote(text) if kind in ("String", "DateTime64") else text


def _map_value_text(value) -> str:
    """Map(String, String) values: strings as they are, other JSON values as their compact JSON text."""
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _default_cell(column_type: Type, column: str) -> str:
    """The cell for an absent value in a column that is not Nullable."""
    if column_type.kind == "String":
        return ""
    if column_type.kind == "Array":
        return "[]"
    if column_type.kind in ("Map", "JSON"):
        return "{}"
    raise ValueError(f"required {column_type.kind} value is missing")


def serialize(column_type: Type, value, column: str, notes: dict) -> str:
    """The CSV cell for `value` (None = absent) in a column of `column_type`."""
    if value is None:
        return NULL if column_type.nullable else _default_cell(column_type, column)
    if column_type.kind in ("Array", "Tuple", "Map"):
        return _literal(column_type, value, column, notes)
    if column_type.kind == "JSON":
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    text = _scalar_text(column_type, value, column)
    if text == NULL:
        raise ValueError("value is the NULL spelling")
    return text


def _walk(value, path):
    """Follow object keys; absent keys and JSON nulls give None. A non-object on the way is an error."""
    for key in path:
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object on the path")
        value = value.get(key)
    return value


# ---------------------------------------------------------------------------
# The plan for one source file: which source column feeds which Bronze column
# ---------------------------------------------------------------------------

def _normalized(name: str) -> str:
    """A column name compared without case and underscores, so CREATED_TIMESTAMP matches createdTimestamp."""
    return name.replace("_", "").lower()


class Plan:
    """What to do for one source file. `columns` are the Bronze columns written, in order; each has a
    source CSV column index, a JSON path inside it (empty = the whole cell) and a type."""

    def __init__(self):
        self.columns = []        # [(bronze name, Type, csv index, json path or None)]
        self.json_indexes = set()
        self.no_source = []      # Bronze columns of the variant that the file has no column for
        self.unused_sources = []  # CSV columns no Bronze column reads


def _find_source(name_without_prefix: str, alias_column, csv_by_normalized_name, json_by_normalized_name):
    """(csv column, path) for a Bronze name without its variant prefix: a CSV column of the same name
    (ignoring case and underscores), or a JSON column named by the first words with the remaining
    words as the key path. None when the file has nothing for it."""
    if alias_column is not None:
        return alias_column, None
    if _normalized(name_without_prefix) in csv_by_normalized_name:
        return csv_by_normalized_name[_normalized(name_without_prefix)], None
    words = name_without_prefix.split("_")
    for column_words in range(1, len(words)):
        column = json_by_normalized_name.get(_normalized("".join(words[:column_words])))
        if column is not None:
            return column, words[column_words:]
    return None


def build_event_plan(entry: dict, mapping: dict, schema: dict, header: list) -> Plan:
    """Plan for an event file: the nine metadata columns plus every Bronze column of the variant."""
    plan = Plan()
    bronze = {c["name"]: parse_type(c["type"]) for c in schema[entry["bronze_table"]]}
    csv_index = {name: position for position, name in enumerate(header)}
    used = set()
    for source, target in mapping["metadata_sources"].items():
        if source not in csv_index:
            raise ConversionError(f"{entry['source']}: required column {source} is missing from the header; "
                                  "re-export the extract with that column")
        plan.columns.append((target, bronze[target], csv_index[source], None))
        used.add(source)
    csv_by_normalized_name = {_normalized(h): h for h in header if h not in mapping["metadata_sources"]}
    json_by_normalized_name = {_normalized(h): h for h in header if h in JSON_SOURCE_COLUMNS}
    aliases = entry.get("column_aliases", {})
    unknown_aliases = [alias for alias in aliases if alias not in bronze]
    if unknown_aliases:
        raise ConversionError(f"{entry['source']}: alias for unknown Bronze column(s) {unknown_aliases}")
    for name, column_type in bronze.items():
        if not name.startswith(entry["prefix"]):
            continue
        found = _find_source(name[len(entry["prefix"]):], aliases.get(name), csv_by_normalized_name,
                             json_by_normalized_name)
        if found is None:
            plan.no_source.append(name)
            continue
        column, path = found
        if column not in header:
            raise ConversionError(f"{entry['source']}: alias column {column} for {name} is not in the header")
        plan.columns.append((name, column_type, csv_index[column], path))
        used.add(column)
    plan.unused_sources = [h for h in header if h not in used]
    plan.json_indexes = {index for _, _, index, path in plan.columns
                         if path is not None or header[index] in JSON_SOURCE_COLUMNS}
    return plan


def build_locations_plan(location_entry: dict, schema: dict, header: list) -> Plan:
    plan = Plan()
    bronze = {c["name"]: parse_type(c["type"]) for c in schema[location_entry["table"]]}
    csv_index = {name: position for position, name in enumerate(header)}
    used = set()
    for target, source in location_entry["column_sources"].items():
        if source not in csv_index:
            raise ConversionError(f"locations: required column {source} is missing from the header; "
                                  "re-export the extract with that column")
        plan.columns.append((target, bronze[target], csv_index[source], None))
        used.add(source)
    unmapped = [name for name in bronze
                if name not in location_entry["column_sources"] and name not in location_entry["left_to_default"]]
    if unmapped:
        raise ConversionError(f"locations: Bronze column(s) {unmapped} have neither a source nor a default")
    plan.unused_sources = [h for h in header if h not in used]
    plan.json_indexes = {index for _, column_type, index, _ in plan.columns if column_type.kind == "JSON"}
    return plan


# ---------------------------------------------------------------------------
# Converting the rows of one file
# ---------------------------------------------------------------------------

class FileReport:
    """The counts and settings recorded for one converted file; as_dict() is its entry in the report."""

    def __init__(self, source, table, variant, path):
        self.source, self.table, self.variant, self.path = source, table, variant, path
        self.rows_read = self.rows_filtered = self.rows_written = 0
        self.rows_outside_window = 0  # rows dropped by --from/--until or a cut (not the configuration filter)
        self.rows_other_variant = 0   # rows skipped because their ACTION_TYPE is another variant than the file's
        self.other_variant_breakdown = {}   # "<action type>/<event name>" label -> rows skipped
        self.window = None            # {"from": ..., "until": ...} (each None when open); None for no window or locations
        self.cut_before = None        # the cut applied to this table, 'YYYY-MM-DD HH:MM:SS.mmm', else None
        self.stopped_at_limit = False
        self.seconds = 0.0
        self.no_source = []           # Bronze columns the file has no column for
        self.never_populated = []     # columns with a source that were empty in every row written
        self.unused_sources = []
        self.defaulted_tuple_elements = {}   # column -> count of tuple elements the JSON left out
        self.fingerprint = None       # fingerprint.Fingerprint.as_dict() of the rows written (None for the IDV table)

    def as_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass
class RowRules:
    """What decides which rows are kept and what is counted, besides the column plan."""
    row_filter: Optional[dict] = None       # {"column": ..., "equals": ...}: keep only rows where it matches
    expected_actions: tuple = ()            # ACTION_TYPEs a kept row may carry (the variant's own, and any the file also holds)
    decode_columns: tuple = ()              # source columns holding a JSON-encoded string, decoded first
    event_time: Optional[tuple] = None      # (source column, from_ms, until_ms); an end is None when open
    tally: Optional["fingerprint.Fingerprint"] = None
    tally_columns: tuple = ()               # source columns whose raw text feeds the tally, in add_* order


@dataclass
class RowStream:
    """The rows of one file ready to write: the header, the generator of cells, and the fingerprint the
    generator fills as it goes (None for the IDV table, which the driver does not load)."""
    column_names: list
    rows: Iterator
    tally: Optional["fingerprint.Fingerprint"]


def _parse_json_cell(text: str):
    """The parsed JSON of a cell; an empty cell and a JSON null are both None."""
    return json.loads(text) if text else None


def _cell(column_type, name, row, index, path, parsed_json, notes) -> str:
    """The cell for one Bronze column of one row. A cell that is empty counts as absent."""
    if index in parsed_json:
        value = parsed_json[index]
        return serialize(column_type, value if path is None else _walk(value, path), name, notes)
    return serialize(column_type, row[index] or None, name, notes)


def _column_failure(plan, row, parsed_json, notes, header, source_name, row_number) -> ConversionError:
    """Name the column behind a failed row by converting column by column; the value is shown only
    as a mask, and JSON content not at all."""
    for name, column_type, index, path in plan.columns:
        try:
            _cell(column_type, name, row, index, path, parsed_json, notes)
        except (ValueError, TypeError, RecursionError) as error:
            where = f"key {'.'.join(path)} of the JSON in {header[index]}" if path else header[index]
            shape = f"; value shape {mask(row[index])}" if index not in parsed_json else ""
            return ConversionError(
                f"{source_name} row {row_number}: {where} -> Bronze {name} ({column_type.kind}): {error}{shape}")
    return ConversionError(f"{source_name} row {row_number}: conversion failed")


def _event_time_ms(cell: str, source_name: str, row_number: int) -> int:
    try:
        return iso_to_epoch_ms(cell)
    except ValueError:
        raise ConversionError(f"{source_name} row {row_number}: OCCURRED_AT is not an ISO timestamp, "
                              f"value shape {mask(cell)}") from None


def _is_outside(event_ms: int, from_ms: Optional[int], until_ms: Optional[int]) -> bool:
    """True when the time is before `from_ms` or after `until_ms` (None = open). Both ends are inclusive:
    a row exactly at either end is inside. The ClickHouse predicate of the driver (Window.predicate) says the
    same in SQL, and the two must stay identical."""
    return (from_ms is not None and event_ms < from_ms) or (until_ms is not None and event_ms > until_ms)


def _decode_json_strings(row: list, decode_indexes: list, source_name: str, row_number: int) -> None:
    """Replace, in place, a cell holding a JSON-encoded string by the string it encodes."""
    try:
        for index in decode_indexes:
            if row[index]:
                decoded = json.loads(row[index])
                if not isinstance(decoded, str):
                    raise ValueError("expected a JSON string")
                row[index] = decoded
    except ValueError as error:
        raise ConversionError(f"{source_name} row {row_number}: a JSON-encoded string column "
                              f"does not decode ({error})") from None


def _parse_json_cells(row: list, json_indexes: list, header: list, source_name: str, row_number: int) -> dict:
    """{column index: parsed JSON} for the row's JSON columns; parsed once, read by every Bronze column that
    takes a key path out of the same cell."""
    parsed = {}
    for index in json_indexes:
        try:
            parsed[index] = _parse_json_cell(row[index])
        except ValueError as error:
            raise ConversionError(f"{source_name} row {row_number}: column {header[index]} is not valid "
                                  f"JSON ({error})") from None
    return parsed


def _add_to_tally(tally, raw_values: list, source_name: str, row_number: int) -> None:
    try:
        (tally.add_event if tally.kind == fingerprint.EVENT_KIND else tally.add_location)(*raw_values)
    except ValueError:
        raise ConversionError(f"{source_name} row {row_number}: the fingerprint cannot read the "
                              f"event time, value shape {mask(raw_values[-1])}") from None


def convert_rows(plan: Plan, header: list, rows, source_name: str, report: FileReport, limit: Optional[int],
                 rules: RowRules) -> Iterator[list]:
    """Yield the converted rows (lists of cells) and count them into `report`. For every row written, adds the
    raw strings of rules.tally_columns to rules.tally, read before any conversion; dropped rows are not
    counted. rules.event_time = (source column, from_ms, until_ms): a row whose event time in epoch
    milliseconds is below from_ms or above until_ms (None = open, both inclusive) is counted in
    report.rows_outside_window and dropped. Stops after `limit` rows written (a trial).

    Every row is counted in exactly one of: written, other variant, filtered, outside the window. The tests
    run in that order: the variant check first (a row of another variant is not this file's whatever its
    other columns say), then the configuration row filter (custom-settings rule), then the event-time window."""
    width = len(header)
    notes = report.defaulted_tuple_elements
    populated = [0] * len(plan.columns)
    json_indexes = sorted(plan.json_indexes)
    filter_index = header.index(rules.row_filter["column"]) if rules.row_filter else None
    action_index = header.index("ACTION_TYPE") if rules.expected_actions else None
    event_name_index = header.index("EVENT_NAME") if rules.expected_actions and "EVENT_NAME" in header else None
    decode_indexes = [header.index(c) for c in rules.decode_columns if c in header]
    tally_indexes = [header.index(c) for c in rules.tally_columns]
    time_index, from_ms, until_ms = (None, None, None)
    if rules.event_time:
        time_index, from_ms, until_ms = header.index(rules.event_time[0]), rules.event_time[1], rules.event_time[2]
    for row in rows:
        report.rows_read += 1
        if len(row) != width:
            raise ConversionError(f"{source_name} row {report.rows_read}: {len(row)} fields, header has {width}")
        if action_index is not None and row[action_index] not in rules.expected_actions:
            if not row[action_index]:
                raise ConversionError(f"{source_name} row {report.rows_read}: ACTION_TYPE is empty, so the row "
                                      "cannot be assigned to a variant")
            _count_other_variant(report, row[action_index],
                                 row[event_name_index] if event_name_index is not None else "")
            continue
        if filter_index is not None and row[filter_index] != rules.row_filter["equals"]:
            report.rows_filtered += 1
            continue
        if time_index is not None and _is_outside(_event_time_ms(row[time_index], source_name, report.rows_read),
                                                  from_ms, until_ms):
            report.rows_outside_window += 1
            continue
        raw_values = [row[index] for index in tally_indexes]
        _decode_json_strings(row, decode_indexes, source_name, report.rows_read)
        parsed_json = _parse_json_cells(row, json_indexes, header, source_name, report.rows_read)
        try:
            cells = [_cell(column_type, name, row, index, path, parsed_json, notes)
                     for name, column_type, index, path in plan.columns]
        except (ValueError, TypeError, RecursionError):
            raise _column_failure(plan, row, parsed_json, notes, header, source_name, report.rows_read) from None
        for position, cell in enumerate(cells):
            if cell not in (NULL, "", "[]", "{}"):
                populated[position] += 1
        if rules.tally is not None:
            _add_to_tally(rules.tally, raw_values, source_name, report.rows_read)
        report.rows_written += 1
        yield cells
        if limit is not None and report.rows_written >= limit:
            report.stopped_at_limit = True
            break
    report.never_populated = [plan.columns[position][0] for position, count in enumerate(populated)
                              if count == 0 and report.rows_written]


def _label_text(text: str) -> str:
    """A short categorical label from an ACTION_TYPE or EVENT_NAME cell: whitespace as underscores, cut to
    MAX_LABEL_CHARS. These columns hold event categories, not patient data, so the text may be shown."""
    return re.sub(r"\s+", "_", text.strip())[:MAX_LABEL_CHARS] or "(empty)"


def _accepted_actions(entry: dict) -> tuple:
    """The ACTION_TYPEs a file's rows may carry: the variant's own (or the entry's "action_type" when the file
    names it differently), then any the entry lists in "also_action_types" for event shapes that share the table
    (the Paravision analysis results arrive under two names). Each kept row keeps the ACTION_TYPE it carries."""
    return (entry.get("action_type", entry["variant"]), *entry.get("also_action_types", []))


def _count_other_variant(report: FileReport, action_type: str, event_name: str) -> None:
    """Count one row skipped for carrying another variant's ACTION_TYPE, under its (action type, event name) label.
    Past MAX_OTHER_VARIANT_LABELS distinct labels the new ones are pooled so the report stays small."""
    report.rows_other_variant += 1
    label = f"{_label_text(action_type)}/{_label_text(event_name)}"
    breakdown = report.other_variant_breakdown
    if label not in breakdown and len(breakdown) >= MAX_OTHER_VARIANT_LABELS:
        label = OTHER_LABELS
    breakdown[label] = breakdown.get(label, 0) + 1


def format_breakdown(breakdown: dict) -> str:
    """'label=count label=count' with the biggest first."""
    return " ".join(f"{label}={count:,}" for label, count in sorted(breakdown.items(), key=lambda item: (-item[1], item[0])))


def other_variant_warning_lines(reports: list) -> list:
    """The WARNING block for the files that skipped rows of another variant: [] when none did. Read from
    report entries (the printed report, or a conversion-report.json reused by the load driver)."""
    skipped = [report for report in _by_file_name(reports) if report.get("rows_other_variant")]
    if not skipped:
        return []
    lines = ["WARNING: rows skipped because their ACTION_TYPE is not the variant of the file they are in. They "
             "cannot be loaded into Bronze and are not in the counts. Tell whoever maintains the Snowflake table:"]
    lines += [f"  {os.path.basename(report['path'])}: {report['rows_other_variant']:,} rows skipped: "
              f"{format_breakdown(report.get('other_variant_breakdown', {}))}" for report in skipped]
    return lines


def _check_other_variant_share(report: FileReport, expected_actions: tuple) -> None:
    """Fail the file when the rows skipped as another variant exceed MAX_OTHER_VARIANT_PERCENT of its rows:
    a few foreign rows are a known routing quirk, a large share means the extract is wrong."""
    if report.rows_other_variant * 100 <= report.rows_read * MAX_OTHER_VARIANT_PERCENT:
        return
    raise ConversionError(
        f"{report.source}: {report.rows_other_variant:,} of {report.rows_read:,} rows have an ACTION_TYPE other "
        f"than {' or '.join(map(repr, expected_actions))} ({format_breakdown(report.other_variant_breakdown)}), more than the "
        f"{MAX_OTHER_VARIANT_PERCENT}% allowed. The extract looks wrong: check the Snowflake table before "
        "converting; no file was written for it")


def convert_idv_rows(header: list, rows, source_name: str, schema: dict, idv_entry: dict, report: FileReport,
                     limit: Optional[int], bounds: tuple = (None, None)) -> Iterator[list]:
    """One idv_proofing_events_silver_mv row per inquiry, in the shape generate_data.py writes for it:
    a completed inquiry whose event name and action type carry the status."""
    missing = [c for c in IDV_STATUS_COLUMNS if c not in header]
    if missing:
        raise ConversionError(f"{source_name}: required column(s) {missing} are missing from the header")
    index_of = {c: header.index(c) for c in IDV_STATUS_COLUMNS}
    types = {c["name"]: parse_type(c["type"]) for c in schema[idv_entry["table"]]}
    notes = report.defaulted_tuple_elements
    for row in rows:
        report.rows_read += 1
        if len(row) != len(header):
            raise ConversionError(f"{source_name} row {report.rows_read}: {len(row)} fields, header has {len(header)}")
        if bounds != (None, None) and _is_outside(
                _event_time_ms(row[index_of["OCCURRED_AT"]], source_name, report.rows_read), *bounds):
            report.rows_outside_window += 1
            continue
        status = row[index_of["STATUS"]]
        try:
            verifications = json.loads(row[index_of["VERIFICATIONS"]]) if row[index_of["VERIFICATIONS"]] else []
            if not isinstance(verifications, list):
                raise ValueError("VERIFICATIONS is not a JSON array")
            values = {
                "event_type": idv_entry["variant"], "metadata_tenantId": row[index_of["TENANT_ID"]],
                "metadata_eventName": f"inquiry:{status}", "metadata_actionType": status,
                "inquiry_id": row[index_of["INQUIRY_ID"]], "template_type": row[index_of["TEMPLATE_TYPE"]],
                "env": row[index_of["VENDOR_ENVIRONMENT"]], "completed_at_ts": row[index_of["COMPLETED_AT"]] or None,
                "occurred_at": row[index_of["OCCURRED_AT"]] or None, "verification_count": len(verifications),
            }
            cells = [serialize(types[name], values[name], name, notes) for name in types]
        except (ValueError, TypeError) as error:
            raise ConversionError(f"{source_name} row {report.rows_read}: {error}") from None
        report.rows_written += 1
        yield cells
        if limit is not None and report.rows_written >= limit:
            report.stopped_at_limit = True
            break


# ---------------------------------------------------------------------------
# Converting one file: open it, pick the row stream of its kind, write it atomically
# ---------------------------------------------------------------------------

def _atomic_gzip_writer(final_path: str):
    """(temp path, gzip text file). The caller renames temp to final only after a complete write."""
    descriptor, temp_path = tempfile.mkstemp(prefix=os.path.basename(final_path) + ".", suffix=".tmp",
                                             dir=os.path.dirname(final_path))
    os.close(descriptor)
    return temp_path, gzip.open(temp_path, "wt", newline="", encoding="utf-8", compresslevel=GZIP_COMPRESSION_LEVEL)


def _read_header(reader, path: str) -> list:
    try:
        return next(reader)
    except StopIteration:
        raise ConversionError(f"{path} is empty (no header row); re-export it") from None


def _report_window(task: dict, report: FileReport) -> None:
    report.window = {"from": task["window"]["from"], "until": task["window"]["until"]}


def _event_time_rule(task: dict, time_column: str, report: FileReport) -> Optional[tuple]:
    """(source column, from_ms, until_ms) for an event file when a window or a cut applies, else None, and
    records the window and the cut in the report. A cut is exclusive, so it becomes an inclusive upper bound
    one millisecond earlier; the stricter of the cut and --until wins."""
    if task.get("window") is None:
        return None
    from_ms, until_ms = task["window"]["bounds"]
    cut_ms = task.get("cut_ms")
    if cut_ms is not None:
        until_ms = cut_ms - 1 if until_ms is None else min(until_ms, cut_ms - 1)
    _report_window(task, report)
    report.cut_before = format_ms(cut_ms) if cut_ms is not None else None
    return (time_column, from_ms, until_ms)


def _event_stream(task: dict, header: list, reader, report: FileReport) -> RowStream:
    entry, mapping = task["entry"], task["mapping"]
    plan = build_event_plan(entry, mapping, task["schema"], header)
    row_filter = entry.get("row_filter")
    if row_filter and task["options"].get(row_filter.get("lifted_by")):
        row_filter = None
    report.no_source, report.unused_sources = plan.no_source, plan.unused_sources
    source_of = {target: source for source, target in mapping["metadata_sources"].items()}
    tally = fingerprint.Fingerprint(fingerprint.EVENT_KIND)
    rules = RowRules(row_filter=row_filter, expected_actions=_accepted_actions(entry),
                     decode_columns=entry.get("json_string_columns", []), tally=tally,
                     tally_columns=[source_of[c] for c in FINGERPRINT_EVENT_COLUMNS],
                     event_time=_event_time_rule(task, source_of[EVENT_TIME_TARGET], report))
    rows = convert_rows(plan, header, reader, task["source"], report, task["limit"], rules)
    return RowStream([c[0] for c in plan.columns], rows, tally)


def _locations_stream(task: dict, header: list, reader, report: FileReport) -> RowStream:
    mapping = task["mapping"]
    plan = build_locations_plan(mapping["locations"], task["schema"], header)
    report.unused_sources = plan.unused_sources
    sources = mapping["locations"]["column_sources"]
    tally = fingerprint.Fingerprint(fingerprint.LOCATIONS_KIND)
    rules = RowRules(tally=tally, tally_columns=[sources["tenant_id"], sources["id"]])
    rows = convert_rows(plan, header, reader, task["source"], report, task["limit"], rules)
    return RowStream([c[0] for c in plan.columns], rows, tally)


def _idv_stream(task: dict, header: list, reader, report: FileReport) -> RowStream:
    idv_entry = task["mapping"]["idv"]
    bounds = (None, None)
    if task.get("window") is not None:
        bounds = task["window"]["bounds"]
        _report_window(task, report)
    rows = convert_idv_rows(header, reader, task["source"], task["schema"], idv_entry, report, task["limit"], bounds)
    # No tally: the driver does not load this table, so there is nothing to check a load against.
    return RowStream([c["name"] for c in task["schema"][idv_entry["table"]]], rows, None)


_STREAM_BUILDERS = {"event": _event_stream, "locations": _locations_stream, "idv": _idv_stream}


def _write_rows(out, stream: RowStream, report: FileReport, source_name: str) -> None:
    writer = csv.writer(out, quoting=csv.QUOTE_MINIMAL)
    writer.writerow(stream.column_names)
    for cells in stream.rows:
        writer.writerow(cells)
        if report.rows_read % PROGRESS_EVERY_ROWS == 0:
            print(f"  {source_name}: {report.rows_read:,} rows read", file=sys.stderr, flush=True)


def _readable_failure(error: BaseException, source_name: str, report: FileReport) -> Optional[ConversionError]:
    """A ConversionError for the two read failures that have a plain-words form, else None (re-raise as is)."""
    if isinstance(error, UnicodeDecodeError):
        return ConversionError(f"{source_name}: the file is not valid UTF-8 near byte {error.start}; "
                               "re-export it as UTF-8")
    if isinstance(error, csv.Error):
        return ConversionError(f"{source_name}: not parseable as CSV after row {report.rows_read}: {error}")
    return None


def convert_file(task: dict) -> dict:
    """Convert one source file (a worker entry point; `task` and the result are plain dicts so they
    pass between processes). Raises ConversionError and leaves no partial output: the rows go to a
    temporary file that replaces the final name only after the last row."""
    started = time.monotonic()
    source_name = task["source"]
    path = os.path.join(task["input_dir"], source_name + ".csv")
    final_path = os.path.join(task["output_dir"], f"{task['table']}__{task['variant']}.csv.gz")
    report = FileReport(source_name, task["table"], task["variant"], final_path)
    temp_path, out = _atomic_gzip_writer(final_path)
    try:
        with open(path, newline="", encoding="utf-8") as source_file, out:
            reader = csv.reader(source_file)
            stream = _STREAM_BUILDERS[task["kind"]](task, _read_header(reader, path), reader, report)
            _write_rows(out, stream, report, source_name)
            if task["kind"] == "event":
                _check_other_variant_share(report, _accepted_actions(task["entry"]))
        os.replace(temp_path, final_path)
        report.fingerprint = stream.tally.as_dict() if stream.tally is not None else None
    except BaseException as error:
        try:
            os.unlink(temp_path)
        except OSError:
            pass
        readable = _readable_failure(error, source_name, report)
        if readable is not None:
            raise readable from None
        raise
    report.seconds = time.monotonic() - started
    return report.as_dict()


# ---------------------------------------------------------------------------
# Selecting what to convert
# ---------------------------------------------------------------------------

def load_config(mapping_path: str, schema_path: str) -> tuple:
    """(mapping, schema) parsed from the two JSON files that ship next to this script."""
    for config_path in (mapping_path, schema_path):
        if not os.path.isfile(config_path):
            raise ConversionError(f"{config_path} not found; it ships next to this script (restore it from "
                                  "git), or pass its location with --mapping or --schema")
    with open(mapping_path, encoding="utf-8") as f:
        mapping = json.load(f)
    with open(schema_path, encoding="utf-8") as f:
        schema = json.load(f)
    return mapping, schema


def _names_of(entry: dict) -> set:
    return {entry["source"], entry["bronze_table"], *entry.get("names", [])}


def select_tasks(mapping: dict, include: list, exclude: list, with_idv: bool) -> list:
    """The (kind, entry) to convert: the default-on tables, plus --include, minus --exclude, plus the
    locations table and, with --idv, the inquiry table. Names are checked: a typo is an error."""
    entries = mapping["entries"]
    known = {name for entry in entries for name in _names_of(entry)} | {mapping["locations"]["source"]}
    unknown = sorted((set(include) | set(exclude)) - known)
    if unknown:
        raise ConversionError(f"unknown table name(s) {unknown}; known: {sorted(known)}")
    chosen = []
    for entry in entries:
        selected = (entry["default"] or bool(_names_of(entry) & set(include))) and not (_names_of(entry) & set(exclude))
        if selected:
            chosen.append(("event", entry))
    if mapping["locations"]["source"] not in exclude:
        chosen.append(("locations", mapping["locations"]))
    if with_idv:
        chosen.append(("idv", mapping["idv"]))
    return chosen


def read_cuts(path: str, mapping: dict) -> dict:
    """{Bronze table: exclusive upper bound in epoch ms} from a cuts file: a JSON object of table name to
    'YYYY-MM-DD HH:MM:SS.mmm'. Only the Bronze event tables of the mapping take a cut."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as error:
        raise ConversionError(f"cannot read the cuts file {path}: {type(error).__name__}") from None
    if not isinstance(data, dict):
        raise ConversionError("the cuts file must hold a JSON object of table name to timestamp")
    event_tables = {entry["bronze_table"] for entry in mapping["entries"]}
    cuts = {}
    for table, text in data.items():
        if table not in event_tables:
            raise ConversionError(f"the cuts file names {table!r}, which is not a Bronze event table; "
                                  f"known: {sorted(event_tables)}")
        try:
            cuts[table] = parse_cut(text, f"the cut for {table}")
        except ValueError as error:
            raise ConversionError(str(error)) from None
    return cuts


def window_bounds(from_text: Optional[str], until_text: Optional[str]) -> tuple:
    """(from_ms, until_ms) in epoch ms of --from and --until, None for an open end. Raises ConversionError."""
    try:
        from_ms = parse_window_bound(from_text, "--from") if from_text is not None else None
        until_ms = parse_window_bound(until_text, "--until") if until_text is not None else None
    except ValueError as error:
        raise ConversionError(str(error)) from None
    if from_ms is not None and until_ms is not None and from_ms > until_ms:
        raise ConversionError("--from is later than --until")
    return from_ms, until_ms


# ---------------------------------------------------------------------------
# Running the whole conversion
# ---------------------------------------------------------------------------

def _build_tasks(args, mapping: dict, schema: dict, chosen: list) -> list:
    """One task dict per source file. A task is plain data, so it can be sent to a worker process."""
    window = None
    if args.from_ts is not None or args.until is not None or args.cuts_file:
        window = {"from": args.from_ts, "until": args.until, "bounds": window_bounds(args.from_ts, args.until)}
    cuts = read_cuts(args.cuts_file, mapping) if args.cuts_file else {}
    tasks = []
    for kind, entry in chosen:
        source = entry["source"]
        path = os.path.join(args.input_dir, source + ".csv")
        if not os.path.isfile(path):
            raise ConversionError(f"{path} not found; the extract directory lacks {source}.csv "
                                  f"(use --exclude {source} to skip it)")
        if kind == "event" and entry.get("off_reason"):
            print(f"WARNING: converting {source}, which is off by default because it {entry['off_reason']}.",
                  file=sys.stderr)
        table = entry["bronze_table"] if kind == "event" else entry["table"]
        tasks.append({"kind": kind, "entry": entry, "source": source, "table": table, "variant": entry["variant"],
                      "input_dir": args.input_dir, "output_dir": args.output_dir, "schema": schema,
                      "mapping": mapping, "limit": args.limit_rows, "options": {"all_config": args.all_config},
                      "size": os.path.getsize(path),
                      "window": window if kind != "locations" else None,   # locations has no event time
                      "cut_ms": cuts.get(table) if kind == "event" else None})
    return tasks


def _run_tasks(tasks: list, jobs: int) -> list:
    """The report entry of every task, in task order. The biggest files go first so the last worker is not
    the slow one. With several jobs, every failure is collected and reported together."""
    tasks.sort(key=lambda task: -task["size"])
    if jobs == 1:
        return [convert_file(task) for task in tasks]
    reports = []
    with ProcessPoolExecutor(max_workers=jobs) as pool:
        futures = [pool.submit(convert_file, task) for task in tasks]
        messages = []
        for future in futures:
            try:
                reports.append(future.result())
            except ConversionError as error:
                messages.append(str(error))
                for other in futures:
                    other.cancel()
        if messages:
            raise ConversionError("\n".join(messages))
    return reports


def _convert_all(args) -> list:
    mapping, schema = load_config(args.mapping, args.schema)
    chosen = select_tasks(mapping, args.include, args.exclude, args.idv)
    tasks = _build_tasks(args, mapping, schema, chosen)
    os.makedirs(args.output_dir, exist_ok=True)
    return _run_tasks(tasks, args.jobs)


# ---------------------------------------------------------------------------
# The printed report and conversion-report.json
# ---------------------------------------------------------------------------

def _by_file_name(reports: list) -> list:
    return sorted(reports, key=lambda report: os.path.basename(report["path"]))


def _print_counts_table(reports: list, windowed: bool) -> None:
    outside_header = f" {'outside':>10}" if windowed else ""
    skipped = any(report.get("rows_other_variant") for report in reports)
    skipped_header = f" {'skipped':>8}" if skipped else ""
    print(f"{'file':<62} {'read':>12} {'filtered':>10}{outside_header}{skipped_header} {'written':>12} {'seconds':>8}")
    for report in _by_file_name(reports):
        flag = "  (stopped at --limit-rows)" if report["stopped_at_limit"] else ""
        outside = f" {report.get('rows_outside_window', 0):>10,}" if windowed else ""
        other = f" {report.get('rows_other_variant', 0):>8,}" if skipped else ""
        print(f"{os.path.basename(report['path']):<62} {report['rows_read']:>12,} {report['rows_filtered']:>10,}{outside}{other} "
              f"{report['rows_written']:>12,} {report['seconds']:>8.1f}{flag}")


def _print_window_notes(reports: list) -> None:
    window = next(report["window"] for report in reports if report.get("window") is not None)
    print(f"\nevent-time window (UTC, both ends inclusive; 'outside' counts rows outside it or at/after a cut): "
          f"from {window['from'] or 'the start'} until {window['until'] or 'the end'}")
    for report in _by_file_name(reports):
        if report.get("cut_before"):
            print(f"{os.path.basename(report['path'])}: only rows before {report['cut_before']}")


def _print_column_notes(reports: list) -> None:
    """Per file: the columns that were never filled, which usually means the extract lacks the data."""
    for report in _by_file_name(reports):
        file_name = os.path.basename(report["path"])
        for label, key in (("no source column", "no_source"), ("empty in every row written", "never_populated"),
                           ("source column not used", "unused_sources")):
            if report[key]:
                print(f"{file_name}: {label}: {', '.join(report[key])}")
        for column, count in sorted(report["defaulted_tuple_elements"].items()):
            print(f"{file_name}: {column}: {count:,} tuple element(s) absent from the JSON, "
                  "set to the type's default")


def print_report(reports: list, output_dir: str) -> None:
    """Print the counts, then write them (no row values) to <output_dir>/conversion-report.json for the driver."""
    print()
    windowed = any(report.get("window") is not None for report in reports)
    _print_counts_table(reports, windowed)
    if windowed:
        _print_window_notes(reports)
    warning = other_variant_warning_lines(reports)
    if warning:
        print("\n" + "\n".join(warning))
    print()
    _print_column_notes(reports)
    report_path = os.path.join(output_dir, REPORT_FILE_NAME)
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(reports, f, indent=1)
    print(f"\nreport (counts and column names only): {report_path}")


# ---------------------------------------------------------------------------
# The command line
# ---------------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Convert Snowflake event extracts into Bronze-shaped .csv.gz files")
    ap.add_argument("--input-dir", required=True, help="directory holding the extract CSVs")
    ap.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR,
                    help=f"where the .csv.gz files go; keep it outside the repository (default: {DEFAULT_OUTPUT_DIR})")
    ap.add_argument("--include", nargs="*", default=[], metavar="NAME",
                    help="also convert these tables, which are off by default (a source name such as "
                         "patient_audit_consent_saves, its short name consent_saves, or a Bronze table for all "
                         "its variants)")
    ap.add_argument("--exclude", nargs="*", default=[], metavar="NAME", help="do not convert these tables")
    ap.add_argument("--all-config", action="store_true",
                    help="keep every configuration_audit row, not only the custom-settings rows the views read")
    ap.add_argument("--idv", action="store_true",
                    help="also convert id_proofing_inquiries into idv_proofing_events_silver_mv rows (database icp_idv)")
    ap.add_argument("--limit-rows", type=int, default=None, metavar="N",
                    help="write at most N rows per file (rows that pass the filters), for a trial run")
    ap.add_argument("--from", dest="from_ts", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
                    help="keep only rows whose event time (OCCURRED_AT, UTC) is at or after this; event tables "
                         "and --idv inquiries, not locations")
    ap.add_argument("--until", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
                    help="keep only rows whose event time is at or before this (inclusive, at millisecond "
                         "precision, like the exporter's --until)")
    ap.add_argument("--cuts-file", default=None, metavar="FILE",
                    help="JSON object of Bronze table to 'YYYY-MM-DD HH:MM:SS.mmm': only rows strictly before "
                         "that time are written for the table; applies together with --from/--until")
    ap.add_argument("--jobs", type=int, default=1, help="files to convert in parallel, in separate processes")
    ap.add_argument("--mapping", default=os.path.join(HERE, "snowflake_extract_mapping.json"))
    ap.add_argument("--schema", default=os.path.join(HERE, "bronze_schema.json"))
    return ap


def main(argv=None) -> None:
    ap = _build_parser()
    args = ap.parse_args(argv)
    if args.jobs < 1:
        ap.error("--jobs must be >= 1")
    if args.limit_rows is not None and args.limit_rows < 1:
        ap.error("--limit-rows must be >= 1")
    try:
        window_bounds(args.from_ts, args.until)
    except ConversionError as error:
        sys.exit(f"ERROR: {error}")
    if not os.path.isdir(args.input_dir):
        ap.error(f"--input-dir {args.input_dir} is not a directory")
    if repo_guard.is_inside_repo(args.output_dir):
        ap.error("--output-dir is inside the repository; converted output holds real patient data and must stay outside it")
    if "consent_saves" in args.include:
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)
    try:
        reports = _convert_all(args)
    except ConversionError as error:
        sys.exit(f"ERROR: {error}")
    print_report(reports, args.output_dir)


if __name__ == "__main__":
    main()
