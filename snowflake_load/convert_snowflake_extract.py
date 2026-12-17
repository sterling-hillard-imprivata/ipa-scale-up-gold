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
    python3 convert_snowflake_extract.py ... --include consent_saves  # tables that are off by default

The extracts and the converted files hold real patient data. Keep both out of the repository (the
default output directory is outside it) and never print a value: every message below names columns
and shows a value only as a mask (letters a, digits 9).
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

import fingerprint

HERE = os.path.dirname(os.path.abspath(__file__))
# The folder is one level inside the repository; output anywhere under the root is refused, not just here.
REPO_ROOT = os.path.dirname(HERE)
DEFAULT_OUTPUT_DIR = os.path.join(tempfile.gettempdir(), "snowflake-bronze-converted")

# ClickHouse's CSV reader takes this as NULL (the same spelling generate_data.py writes).
NULL = r"\N"

# Fields hold multi-line JSON, and a few are large.
csv.field_size_limit(1 << 30)


class ConversionError(Exception):
    """A value or file that cannot be converted. The message never contains a data value."""


def mask(value, limit=40) -> str:
    """The shape of a value, safe to show: uuids as <uuid>, letters as a, digits as 9, runs collapsed."""
    s = re.sub(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", "\0", str(value))
    s = re.sub(r"[^\W\d_]", "a", s)
    s = re.sub(r"\d", "9", s)
    return re.sub(r"a+", "a", re.sub(r"9+", "9", s))[:limit].replace("\0", "<uuid>")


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
    parts, depth, quote, start = [], 0, False, 0
    for i, ch in enumerate(text):
        if ch == "'":
            quote = not quote
        elif quote:
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
    parts.append(text[start:].strip())
    return parts


def parse_type(text: str) -> Type:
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
        return Type("Map", [parse_type(p) for p in params])
    if head == "Tuple":
        elements = []
        for p in params:
            name, _, element_type = p.partition(" ")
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

_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?Z?$")
_INT = re.compile(r"-?\d+$")
_EPOCH_ORDINAL = datetime.date(1970, 1, 1).toordinal()
_day_ms_cache = {}


def _parse_iso(text: str):
    """(epoch milliseconds of the whole second, fraction digits) of 'YYYY-MM-DD[T ]HH:MM:SS[.f...]',
    read as UTC. Raises ValueError on anything else, including impossible dates."""
    m = _ISO.match(text)
    if m is None:
        raise ValueError("not an ISO timestamp")
    year, month, day, hour, minute, second, fraction = m.groups()
    day_ms = _day_ms_cache.get(text[:10])
    if day_ms is None:
        day_ms = (datetime.date(int(year), int(month), int(day)).toordinal() - _EPOCH_ORDINAL) * 86_400_000
        _day_ms_cache[text[:10]] = day_ms
    if int(hour) > 23 or int(minute) > 59 or int(second) > 59:
        raise ValueError("time of day out of range")
    return day_ms + ((int(hour) * 60 + int(minute)) * 60 + int(second)) * 1000, fraction or ""


def iso_to_epoch_ms(text: str) -> int:
    """Epoch milliseconds; digits below the millisecond are dropped."""
    whole_ms, fraction = _parse_iso(text)
    return whole_ms + int(fraction[:3].ljust(3, "0"))


def iso_to_datetime64(text: str, precision: int) -> str:
    """'YYYY-MM-DD HH:MM:SS.fff...' with exactly `precision` fraction digits (cut or zero-padded)."""
    _parse_iso(text)
    base = f"{text[:10]} {text[11:19]}"
    return f"{base}.{text[20:].rstrip('Z')[:precision].ljust(precision, '0')}" if precision else base


def to_int(value) -> int:
    if isinstance(value, str) and _INT.match(value):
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
    return name == "metadata_occurredAt" or name.lower().endswith("timestamp")


# ---------------------------------------------------------------------------
# Serializing a value by its Bronze type
# ---------------------------------------------------------------------------

def _quote(text: str) -> str:
    """A ClickHouse quoted string literal, as ClickHouse's CSV reader parses it inside an array,
    tuple or map: backslash escapes, not doubled quotes."""
    out = text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r") \
              .replace("\t", "\\t").replace("\0", "\\0")
    return f"'{out}'"


def _scalar_text(t: Type, value, column: str) -> str:
    """The unquoted text of a scalar `value` (a str from a CSV cell, or a JSON value) of type t."""
    kind = t.kind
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
        return iso_to_datetime64(value, t.args[0])
    raise ValueError(f"{kind} is not a scalar type")


def _default_literal(t: Type) -> str:
    """ClickHouse's default for t, used for a tuple element that the JSON leaves out."""
    return {"String": "''", "Array": "[]", "Map": "{}"}.get(t.kind) or (
        "(" + ",".join(_default_literal(el) for _, el in t.args) + ")" if t.kind == "Tuple" else "0")


def _literal(t: Type, value, column: str, notes) -> str:
    """`value` as a ClickHouse literal for use inside an Array, Tuple or Map. A missing tuple
    element becomes the type's default and is counted in `notes` under the column's name."""
    kind = t.kind
    if kind == "Array":
        if not isinstance(value, list):
            raise ValueError("expected a JSON array")
        return "[" + ",".join(_literal(t.args[0], v, column, notes) for v in value) + "]"
    if kind == "Tuple":
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        parts = []
        for name, element in t.args:
            v = value.get(name)
            if v is None:
                notes[column] = notes.get(column, 0) + 1
                parts.append(_default_literal(element))
            else:
                parts.append(_literal(element, v, column, notes))
        return "(" + ",".join(parts) + ")"
    if kind == "Map":
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        return "{" + ",".join(f"{_quote(k)}:{_quote(_map_value_text(v))}" for k, v in value.items()) + "}"
    text = _scalar_text(t, value, column)
    return _quote(text) if kind in ("String", "DateTime64") else text


def _map_value_text(value) -> str:
    """Map(String, String) values: strings as they are, other JSON values as their compact JSON text."""
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _default_cell(t: Type, column: str) -> str:
    """The cell for an absent value in a column that is not Nullable."""
    if t.kind == "String":
        return ""
    if t.kind == "Array":
        return "[]"
    if t.kind in ("Map", "JSON"):
        return "{}"
    raise ValueError(f"required {t.kind} value is missing")


def serialize(t: Type, value, column: str, notes) -> str:
    """The CSV cell for `value` (None = absent) in a column of type t."""
    if value is None:
        return NULL if t.nullable else _default_cell(t, column)
    if t.kind in ("Array", "Tuple", "Map"):
        return _literal(t, value, column, notes)
    if t.kind == "JSON":
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    text = _scalar_text(t, value, column)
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

def _norm(name: str) -> str:
    return name.replace("_", "").lower()


class Plan:
    """What to do for one source file. `columns` are the Bronze columns written, in order; each has a
    source CSV column index, a JSON path inside it (empty = the whole cell) and a type."""

    def __init__(self):
        self.columns = []        # [(bronze name, Type, csv index, json path or None)]
        self.json_indexes = set()
        self.no_source = []      # Bronze columns of the variant that the file has no column for
        self.unused_sources = []  # CSV columns no Bronze column reads


def _find_source(rest: str, aliases_hit, csv_by_norm, json_by_norm):
    """(csv column, path) for a Bronze name without its variant prefix: a CSV column of the same name
    (ignoring case and underscores), or a JSON column named by the first words with the remaining
    words as the key path. None when the file has nothing for it."""
    if aliases_hit is not None:
        return aliases_hit, None
    if _norm(rest) in csv_by_norm:
        return csv_by_norm[_norm(rest)], None
    words = rest.split("_")
    for k in range(1, len(words)):
        column = json_by_norm.get(_norm("".join(words[:k])))
        if column is not None:
            return column, words[k:]
    return None


# Source columns whose cells are JSON text (Snowflake VARIANT exported as text).
JSON_SOURCE_COLUMNS = {"MATCH", "MATCHES", "IDENTIFIER", "IDENTIFIERS", "DEVICE_INFO", "ANALYSIS_RESULT",
                       "PATIENT_IDS", "DEMOGRAPHIC_TYPES", "METADATA", "LIVENESS_VALIDNESS", "VERIFICATIONS"}


def build_event_plan(entry, mapping, schema, header) -> Plan:
    """Plan for an event file: the nine metadata columns plus every Bronze column of the variant."""
    plan = Plan()
    bronze = {c["name"]: parse_type(c["type"]) for c in schema[entry["bronze_table"]]}
    csv_index = {name: i for i, name in enumerate(header)}
    used = set()
    for source, target in mapping["metadata_sources"].items():
        if source not in csv_index:
            raise ConversionError(f"{entry['source']}: required column {source} is missing from the header")
        plan.columns.append((target, bronze[target], csv_index[source], None))
        used.add(source)
    csv_by_norm = {_norm(h): h for h in header if h not in mapping["metadata_sources"]}
    json_by_norm = {_norm(h): h for h in header if h in JSON_SOURCE_COLUMNS}
    aliases = entry.get("column_aliases", {})
    unknown_aliases = [a for a in aliases if a not in bronze]
    if unknown_aliases:
        raise ConversionError(f"{entry['source']}: alias for unknown Bronze column(s) {unknown_aliases}")
    for name, t in bronze.items():
        if not name.startswith(entry["prefix"]):
            continue
        found = _find_source(name[len(entry["prefix"]):], aliases.get(name), csv_by_norm, json_by_norm)
        if found is None:
            plan.no_source.append(name)
            continue
        column, path = found
        if column not in header:
            raise ConversionError(f"{entry['source']}: alias column {column} for {name} is not in the header")
        plan.columns.append((name, t, csv_index[column], path))
        used.add(column)
    plan.unused_sources = [h for h in header if h not in used]
    plan.json_indexes = {i for _, _, i, p in plan.columns if p is not None or header[i] in JSON_SOURCE_COLUMNS}
    return plan


def build_locations_plan(loc, schema, header) -> Plan:
    plan = Plan()
    bronze = {c["name"]: parse_type(c["type"]) for c in schema[loc["table"]]}
    csv_index = {name: i for i, name in enumerate(header)}
    used = set()
    for target, source in loc["column_sources"].items():
        if source not in csv_index:
            raise ConversionError(f"locations: required column {source} is missing from the header")
        plan.columns.append((target, bronze[target], csv_index[source], None))
        used.add(source)
    unmapped = [n for n in bronze if n not in loc["column_sources"] and n not in loc["left_to_default"]]
    if unmapped:
        raise ConversionError(f"locations: Bronze column(s) {unmapped} have neither a source nor a default")
    plan.unused_sources = [h for h in header if h not in used]
    plan.json_indexes = {i for n, t, i, p in plan.columns if t.kind == "JSON"}
    return plan


# ---------------------------------------------------------------------------
# Converting one file
# ---------------------------------------------------------------------------

class FileReport:
    def __init__(self, source, table, variant, path):
        self.source, self.table, self.variant, self.path = source, table, variant, path
        self.rows_read = self.rows_filtered = self.rows_written = 0
        self.stopped_at_limit = False
        self.seconds = 0.0
        self.no_source = []           # Bronze columns the file has no column for
        self.never_populated = []     # columns with a source that were empty in every row written
        self.unused_sources = []
        self.defaulted_tuple_elements = {}   # column -> count of tuple elements the JSON left out
        self.fingerprint = None       # fingerprint.Fingerprint.as_dict() of the rows written (None for the IDV table)

    def as_dict(self):
        return dict(self.__dict__)


def _parse_json_cell(text: str):
    """The parsed JSON of a cell; an empty cell and a JSON null are both None."""
    return json.loads(text) if text else None


def _cell(t, name, row, index, path, jsons, notes):
    """The cell for one Bronze column of one row. A cell that is empty counts as absent."""
    if index in jsons:
        value = jsons[index]
        return serialize(t, value if path is None else _walk(value, path), name, notes)
    return serialize(t, row[index] or None, name, notes)


def _column_failure(plan, row, jsons, notes, header, source_name, row_number) -> ConversionError:
    """Name the column behind a failed row by converting column by column; the value is shown only
    as a mask, and JSON content not at all."""
    for name, t, index, path in plan.columns:
        try:
            _cell(t, name, row, index, path, jsons, notes)
        except (ValueError, TypeError, RecursionError) as e:
            where = f"key {'.'.join(path)} of the JSON in {header[index]}" if path else header[index]
            shape = f"; value shape {mask(row[index])}" if index not in jsons else ""
            return ConversionError(
                f"{source_name} row {row_number}: {where} -> Bronze {name} ({t.kind}): {e}{shape}")
    return ConversionError(f"{source_name} row {row_number}: conversion failed")


def convert_rows(plan, header, rows, source_name, report, limit, row_filter, expected_action, decode_columns,
                 tally=None, tally_columns=()):
    """Yield the converted rows (lists of cells). Counts rows into `report`. For every row written, adds
    the raw strings of `tally_columns` (source column names) to the Fingerprint `tally`, read before any
    conversion; dropped rows are not counted."""
    width = len(header)
    notes = report.defaulted_tuple_elements
    populated = [0] * len(plan.columns)
    json_indexes = sorted(plan.json_indexes)
    filter_index = header.index(row_filter["column"]) if row_filter else None
    action_index = header.index("ACTION_TYPE") if expected_action else None
    decode_indexes = [header.index(c) for c in decode_columns if c in header]
    columns = plan.columns
    tally_indexes = [header.index(c) for c in tally_columns]
    for row in rows:
        report.rows_read += 1
        if len(row) != width:
            raise ConversionError(f"{source_name} row {report.rows_read}: {len(row)} fields, header has {width}")
        if filter_index is not None and row[filter_index] != row_filter["equals"]:
            report.rows_filtered += 1
            continue
        if action_index is not None and row[action_index] != expected_action:
            raise ConversionError(f"{source_name} row {report.rows_read}: ACTION_TYPE has shape "
                                  f"{mask(row[action_index])}, expected the variant's {expected_action!r}")
        raw = [row[i] for i in tally_indexes]
        try:
            for i in decode_indexes:
                if row[i]:
                    decoded = json.loads(row[i])
                    if not isinstance(decoded, str):
                        raise ValueError("expected a JSON string")
                    row[i] = decoded
        except ValueError as e:
            raise ConversionError(f"{source_name} row {report.rows_read}: a JSON-encoded string column "
                                  f"does not decode ({e})") from None
        jsons = {}
        for i in json_indexes:
            try:
                jsons[i] = _parse_json_cell(row[i])
            except ValueError as e:
                raise ConversionError(f"{source_name} row {report.rows_read}: column {header[i]} is not valid "
                                      f"JSON ({e})") from None
        try:
            cells = [_cell(t, name, row, index, path, jsons, notes) for name, t, index, path in columns]
        except (ValueError, TypeError, RecursionError):
            raise _column_failure(plan, row, jsons, notes, header, source_name, report.rows_read) from None
        for i, cell in enumerate(cells):
            if cell not in (NULL, "", "[]", "{}"):
                populated[i] += 1
        if tally is not None:
            try:
                (tally.add_event if tally.kind == fingerprint.EVENT_KIND else tally.add_location)(*raw)
            except ValueError:
                raise ConversionError(f"{source_name} row {report.rows_read}: the fingerprint cannot read the "
                                      f"event time, value shape {mask(raw[-1])}") from None
        report.rows_written += 1
        yield cells
        if limit is not None and report.rows_written >= limit:
            report.stopped_at_limit = True
            break
    report.never_populated = [columns[i][0] for i, n in enumerate(populated) if n == 0 and report.rows_written]


IDV_STATUS_COLUMNS = ("INQUIRY_ID", "TEMPLATE_TYPE", "STATUS", "VERIFICATIONS", "COMPLETED_AT", "OCCURRED_AT",
                      "TENANT_ID", "VENDOR_ENVIRONMENT")


def convert_idv_rows(header, rows, source_name, schema, idv, report, limit):
    """One idv_proofing_events_silver_mv row per inquiry, in the shape generate_data.py writes for it:
    a completed inquiry whose event name and action type carry the status."""
    missing = [c for c in IDV_STATUS_COLUMNS if c not in header]
    if missing:
        raise ConversionError(f"{source_name}: required column(s) {missing} are missing from the header")
    at = {c: header.index(c) for c in IDV_STATUS_COLUMNS}
    types = {c["name"]: parse_type(c["type"]) for c in schema[idv["table"]]}
    notes = report.defaulted_tuple_elements
    for row in rows:
        report.rows_read += 1
        if len(row) != len(header):
            raise ConversionError(f"{source_name} row {report.rows_read}: {len(row)} fields, header has {len(header)}")
        status = row[at["STATUS"]]
        try:
            verifications = json.loads(row[at["VERIFICATIONS"]]) if row[at["VERIFICATIONS"]] else []
            if not isinstance(verifications, list):
                raise ValueError("VERIFICATIONS is not a JSON array")
            values = {
                "event_type": idv["variant"], "metadata_tenantId": row[at["TENANT_ID"]],
                "metadata_eventName": f"inquiry:{status}", "metadata_actionType": status,
                "inquiry_id": row[at["INQUIRY_ID"]], "template_type": row[at["TEMPLATE_TYPE"]],
                "env": row[at["VENDOR_ENVIRONMENT"]], "completed_at_ts": row[at["COMPLETED_AT"]] or None,
                "occurred_at": row[at["OCCURRED_AT"]] or None, "verification_count": len(verifications),
            }
            cells = [serialize(types[c], values[c], c, notes) for c in types]
        except (ValueError, TypeError) as e:
            raise ConversionError(f"{source_name} row {report.rows_read}: {e}") from None
        report.rows_written += 1
        yield cells
        if limit is not None and report.rows_written >= limit:
            report.stopped_at_limit = True
            break


def _atomic_gzip_writer(final_path):
    """(temp path, gzip text file). The caller renames temp to final only after a complete write."""
    fd, temp = tempfile.mkstemp(prefix=os.path.basename(final_path) + ".", suffix=".tmp",
                                dir=os.path.dirname(final_path))
    os.close(fd)
    return temp, gzip.open(temp, "wt", newline="", encoding="utf-8", compresslevel=3)


def convert_file(task: dict) -> dict:
    """Convert one source file (a worker entry point; `task` and the result are plain dicts so they
    pass between processes). Raises ConversionError and leaves no partial output."""
    started = time.monotonic()
    source_name = task["source"]
    path = os.path.join(task["input_dir"], source_name + ".csv")
    final = os.path.join(task["output_dir"], f"{task['table']}__{task['variant']}.csv.gz")
    report = FileReport(source_name, task["table"], task["variant"], final)
    schema, mapping = task["schema"], task["mapping"]
    temp, out = _atomic_gzip_writer(final)
    try:
        with open(path, newline="", encoding="utf-8") as f, out:
            reader = csv.reader(f)
            try:
                header = next(reader)
            except StopIteration:
                raise ConversionError(f"{path} is empty (no header row)") from None
            row_filter = None
            expected_action = None
            decode = []
            if task["kind"] == "event":
                entry = task["entry"]
                plan = build_event_plan(entry, mapping, schema, header)
                row_filter = entry.get("row_filter")
                if row_filter and task["options"].get(row_filter.get("lifted_by")):
                    row_filter = None
                expected_action = entry.get("action_type", entry["variant"])
                decode = entry.get("json_string_columns", [])
                names = [c[0] for c in plan.columns]
                report.no_source, report.unused_sources = plan.no_source, plan.unused_sources
                by_target = {t: s for s, t in mapping["metadata_sources"].items()}
                tally = fingerprint.Fingerprint(fingerprint.EVENT_KIND)
                rows = convert_rows(plan, header, reader, source_name, report, task["limit"], row_filter,
                                    expected_action, decode, tally,
                                    [by_target[c] for c in ("metadata_eventId", "metadata_tenantId",
                                                            "metadata_occurredAt")])
            elif task["kind"] == "locations":
                plan = build_locations_plan(mapping["locations"], schema, header)
                names = [c[0] for c in plan.columns]
                report.unused_sources = plan.unused_sources
                sources = mapping["locations"]["column_sources"]
                tally = fingerprint.Fingerprint(fingerprint.LOCATIONS_KIND)
                rows = convert_rows(plan, header, reader, source_name, report, task["limit"], None, None, [],
                                    tally, [sources["tenant_id"], sources["id"]])
            else:
                names = [c["name"] for c in schema[mapping["idv"]["table"]]]
                tally = None     # the IDV table is not loaded by the driver
                rows = convert_idv_rows(header, reader, source_name, schema, mapping["idv"], report, task["limit"])
            writer = csv.writer(out, quoting=csv.QUOTE_MINIMAL)
            writer.writerow(names)
            for cells in rows:
                writer.writerow(cells)
                if report.rows_read % 1_000_000 == 0:
                    print(f"  {source_name}: {report.rows_read:,} rows read", file=sys.stderr, flush=True)
        os.replace(temp, final)
        report.fingerprint = tally.as_dict() if tally is not None else None
    except BaseException as e:
        try:
            os.unlink(temp)
        except OSError:
            pass
        if isinstance(e, UnicodeDecodeError):
            raise ConversionError(f"{source_name}: the file is not valid UTF-8 near byte {e.start}") from None
        if isinstance(e, csv.Error):
            raise ConversionError(f"{source_name}: not parseable as CSV after row {report.rows_read}: {e}") from None
        raise
    report.seconds = time.monotonic() - started
    return report.as_dict()


# ---------------------------------------------------------------------------
# Selecting what to convert, and the command line
# ---------------------------------------------------------------------------

def load_config(mapping_path, schema_path):
    for p in (mapping_path, schema_path):
        if not os.path.isfile(p):
            raise ConversionError(f"{p} not found")
    with open(mapping_path, encoding="utf-8") as f:
        mapping = json.load(f)
    with open(schema_path, encoding="utf-8") as f:
        schema = json.load(f)
    return mapping, schema


def _names_of(entry) -> set:
    return {entry["source"], entry["bronze_table"], *entry.get("names", [])}


def select_tasks(mapping, include, exclude, with_idv) -> list:
    """The (kind, entry) to convert: the default-on tables, plus --include, minus --exclude, plus the
    locations table and, with --idv, the inquiry table. Names are checked: a typo is an error."""
    entries = mapping["entries"]
    known = {n for e in entries for n in _names_of(e)} | {mapping["locations"]["source"]}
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


def _run(args) -> list:
    mapping, schema = load_config(args.mapping, args.schema)
    chosen = select_tasks(mapping, args.include, args.exclude, args.idv)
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
                      "size": os.path.getsize(path)})
    os.makedirs(args.output_dir, exist_ok=True)
    tasks.sort(key=lambda t: -t["size"])   # biggest first keeps the last worker from being the slow one
    if args.jobs == 1:
        return [convert_file(t) for t in tasks]
    reports = []
    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        futures = [pool.submit(convert_file, t) for t in tasks]
        errors = []
        for task, future in zip(tasks, futures):
            try:
                reports.append(future.result())
            except ConversionError as e:
                errors.append(str(e))
                for other in futures:
                    other.cancel()
        if errors:
            raise ConversionError("\n".join(errors))
    return reports


def print_report(reports, output_dir):
    print()
    print(f"{'file':<62} {'read':>12} {'filtered':>10} {'written':>12} {'seconds':>8}")
    for r in sorted(reports, key=lambda r: os.path.basename(r["path"])):
        flag = "  (stopped at --limit-rows)" if r["stopped_at_limit"] else ""
        print(f"{os.path.basename(r['path']):<62} {r['rows_read']:>12,} {r['rows_filtered']:>10,} "
              f"{r['rows_written']:>12,} {r['seconds']:>8.1f}{flag}")
    print()
    for r in sorted(reports, key=lambda r: os.path.basename(r["path"])):
        for label, key in (("no source column", "no_source"), ("empty in every row written", "never_populated"),
                           ("source column not used", "unused_sources")):
            if r[key]:
                print(f"{os.path.basename(r['path'])}: {label}: {', '.join(r[key])}")
        for column, count in sorted(r["defaulted_tuple_elements"].items()):
            print(f"{os.path.basename(r['path'])}: {column}: {count:,} tuple element(s) absent from the JSON, "
                  "set to the type's default")
    report_path = os.path.join(output_dir, "conversion-report.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(reports, f, indent=1)
    print(f"\nreport (counts and column names only): {report_path}")


def _build_parser():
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
    ap.add_argument("--jobs", type=int, default=1, help="files to convert in parallel, in separate processes")
    ap.add_argument("--mapping", default=os.path.join(HERE, "snowflake_extract_mapping.json"))
    ap.add_argument("--schema", default=os.path.join(HERE, "bronze_schema.json"))
    return ap


def main(argv=None):
    ap = _build_parser()
    args = ap.parse_args(argv)
    if args.jobs < 1:
        ap.error("--jobs must be >= 1")
    if args.limit_rows is not None and args.limit_rows < 1:
        ap.error("--limit-rows must be >= 1")
    if not os.path.isdir(args.input_dir):
        ap.error(f"--input-dir {args.input_dir} is not a directory")
    repo = REPO_ROOT + os.sep
    if os.path.abspath(args.output_dir).startswith(repo):
        ap.error("--output-dir is inside the repository; converted output holds real patient data and must stay outside it")
    if "consent_saves" in args.include:
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)
    try:
        reports = _run(args)
    except ConversionError as e:
        sys.exit(f"ERROR: {e}")
    print_report(reports, args.output_dir)


if __name__ == "__main__":
    main()
