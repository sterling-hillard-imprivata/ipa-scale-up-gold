#!/usr/bin/env python3
"""
Convert Snowflake extracts and load them into the Bronze tables of a ClickHouse server, one table at a
time, checking every table's row count and a fingerprint (sums of checksums of its event ids, tenant ids
and event times) against what the conversion read from the source files.

The connection comes from the environment only, so a password is never typed on a command line, shown
in the process list or printed:

    export CH_HOST=<host>  CH_USER=ps_dev_loader
    export CH_PASSWORD_FILE=<file holding the password>      # or CH_PASSWORD

    python3 load_snowflake_extract.py --input-dir <extracts> --dry-run     # preflight + trial, sends nothing
    python3 load_snowflake_extract.py --input-dir <extracts> --yes         # the real load

The landing events (landing_events.csv from the exporter) load into patient_secure.raw_events, unconverted, whenever
the file is in --input-dir (--exclude landing_events leaves it out; --tables raw_events loads it alone); see the
README section "Loading the landing events into raw_events".

Overlap with rows ClickHouse already holds (--overlap skip|replace, --from, --until) is described in the
README section "Overlap with data already in ClickHouse"; replace deletes rows and uses a separate user
(CH_DELETE_USER, CH_DELETE_PASSWORD_FILE or CH_DELETE_PASSWORD).

This sends real patient data. Nothing is inserted without --yes (a replace takes --delete instead). A
table that already holds rows is refused (a rerun would load every row twice, and the loader user cannot TRUNCATE) unless
--allow-nonempty is given. Output is counts, table names and file names only; error text from
ClickHouse, which can quote row values, is shown as a mask plus its error code. The README has a
Troubleshooting table for every message below.

Flow overview
-------------
Plain run (no --overlap, --from or --until), in run_plain():
    1. preflight: connect, count the rows of every target table, then the schema check (the server's
       columns against bronze_schema.json); the tables come from the mapping, or the reused report
    2. convert the extract (or read the reused report)     reads the CSVs, writes <work-dir>/*.csv.gz and
                                                            conversion-report.json; the rows are counted again
    3. print the plan; refuse a table that already holds rows
    4. --dry-run stops here; without --yes stop here too
    5. per table: fingerprint before, load, count check, fingerprint check

Overlap run (--overlap, or --from/--until alone), in run_windowed():
    1. choose the tables                                    from the mapping, or from the reused report
    2. preflight and schema check, then what the mode needs   skip: the cut per table (earliest event now)
                                                            replace/window: rows inside the window now
    3. convert (or check a reused report against the window and the cuts)
    4. print the plan; refuse what would duplicate or delete without a replacement
    5. --dry-run stops here; replace without --delete stops here (the replace dry run); skip and a plain
       window load stop here without --yes; with --delete, --yes is not needed
    6. replace only: connect as the delete user and check its grants on every table
    7. per table: [replace: delete the window, check it is empty] load, count check, fingerprint check

Both runs check the server before converting, so a missing table, a missing grant or a schema that
disagrees with bronze_schema.json is found before a long conversion. Skip must also survey first: it
derives its cuts from ClickHouse and the converter needs them to decide which rows to write. Replace
needs nothing more from ClickHouse to convert, and converts before anything is deleted so that the
replacement rows exist (and the conversion has already passed or failed) before the first delete.

Exit codes
----------
    0   finished: a load, or a dry run, or a replace preview that deleted nothing.
    1   a refusal or failure the program reports: DriverError (this file) or ConversionError (the
        converter, shown by the converter itself). The message goes to stderr after "ERROR: ".
        Anything printed before it says how far the run got; nothing after the failing table was loaded.
    2   the command line was wrong (an unknown option or a value of the wrong type): argparse's usage
        message. Nothing was read or sent.

Exceptions and where each is raised
-----------------------------------
    DriverError                every refusal below, always with a message free of data values and secrets:
        environment            _read_password, _connection_settings, _delete_settings
        options                check_options, Window (a malformed or reversed window), run (missing --input-dir)
        server answers         _query, preflight, check_schema, table_fingerprint, earliest_event, check_delete_grants
        the conversion         convert_extract, _read_report, expected_fingerprints,
                               _refuse_files_the_conversion_did_not_write, check_report_window
        the plan               _narrow_to_requested_tables, _refuse_tables_that_already_hold_rows,
                               _require_yes, _refuse_empty_replacements
        delete and load        delete_window, load_table (loader failure, count mismatch, fingerprint
                               mismatch), _refuse_unfinished_skip_load
    converter.ConversionError  raised inside the converter; the driver turns the ones it triggers itself
                               (window_bounds, load_config, select_tasks) into DriverError.
    RuntimeError               raised by load_clickhouse.Connection for any failed request; never allowed to
                               escape: every call goes through _query or is caught next to the call.
"""

import argparse
import collections
import contextlib
import csv
import gzip
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from typing import Optional

HERE = os.path.dirname(os.path.abspath(__file__))
# The HTTPS loader is shared with the synthetic-data feature and lives in ../common.
COMMON = os.path.join(os.path.dirname(HERE), "common")
sys.path.insert(0, COMMON)

import fingerprint  # noqa: E402
import load_clickhouse  # noqa: E402
import convert_snowflake_extract as converter  # noqa: E402
import dump_bronze_schema  # noqa: E402
import repo_guard  # noqa: E402
from convert_snowflake_extract import mask  # noqa: E402


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DATABASE = "patient_secure"
SCHEMA_FILE = os.path.join(HERE, "bronze_schema.json")
DEFAULT_WORK_DIR = os.path.join(tempfile.gettempdir(), "snowflake-bronze-converted")
DEFAULT_HTTPS_PORT = 8443
DEFAULT_CONVERTER_JOBS = 2

# Locations first: it is reference data the event tables are read against. Then the event tables, the
# large ones (patient audit, activity) before the small. A converted table not listed here (photo_events,
# with --include) loads last.
LOAD_ORDER = ["locations", "patient_audit_events", "activity_events", "data_import_events",
              "face_biometric_events", "configuration_audit_events", "hl7_outbound_events"]

# The only tables --overlap replace may delete from. The table name in a DELETE comes from here, never from
# the arguments or the files.
EVENT_TABLES = ("patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
                "configuration_audit_events", "hl7_outbound_events")
LOCATIONS = "locations"            # no event time: never part of a window, never deleted from
IDV_TABLE = "idv_proofing_events_silver_mv"   # lives in another database; converted on request, never loaded here

# How many offending columns the schema check lists per table, and how many unknown server columns it names.
SCHEMA_MISMATCHES_SHOWN = 10
SCHEMA_EXTRA_COLUMNS_SHOWN = 5

# The trial a plain --dry-run converts when --limit-rows is not given.
DRY_RUN_LIMIT_ROWS = 1000

# A replace warns when the rows to delete are more than this many times the rows that replace them: that
# usually means a window that is too wide or files that are too small, and the delete has no undo.
DELETE_RATIO_WARNING = 2

# The delete runs with mutations_sync = 2 (see delete_window), which makes the HTTP request wait until
# ClickHouse has finished rewriting the data parts. On a large table that can take far longer than a
# load request (load_clickhouse's default is two minutes), so the delete connection gets an hour.
DELETE_TIMEOUT_SECONDS = 3600
WAIT_FOR_MUTATION_SETTING = "mutations_sync = 2"

# Written into the work directory just before a skip load of a table and removed when that table is
# verified. If the load fails it stays, and the driver refuses to start another skip load until an admin
# has cleaned the table and deleted the file: a new run would derive a new, older cut from the partial
# rows and silently skip everything that had not been loaded yet. See _skip_recovery.
IN_PROGRESS_FILE = "skip-load-in-progress.json"

REPORT_FILE = converter.REPORT_FILE_NAME
CONVERTED_SUFFIX = ".csv.gz"
BYTES_PER_MB = 1_048_576
ERROR_MASK_LIMIT_CHARS = 160       # how much of a ClickHouse error is shown, as a mask

# Substrings of ClickHouse's HTTP error text. ClickHouse answers a failed query with HTTP 4xx/5xx and a body
# that starts "Code: <number>. DB::Exception: ..." followed by the error name in parentheses.
CLICKHOUSE_UNKNOWN_TABLE = ("Code: 60", "UNKNOWN_TABLE")
CLICKHOUSE_ACCESS_DENIED = ("Code: 497", "ACCESS_DENIED")
# load_clickhouse.Connection words a failed connection (not an answer from ClickHouse) like this; such a text
# holds a host name and a network reason, never a row value, so it is shown as it is.
CONNECTION_FAILURE_PREFIXES = ("connection to ", "no answer from ")

SECRET_ENVIRONMENT_VARIABLES = frozenset({"CH_PASSWORD", "CH_PASSWORD_FILE", "CH_DELETE_PASSWORD",
                                          "CH_DELETE_PASSWORD_FILE"})
CONSENT_SAVE_NAMES = ("consent_saves", "patient_audit_consent_saves")

OVERLAP_SKIP, OVERLAP_REPLACE = "skip", "replace"


class DriverError(Exception):
    """A refusal or failure with a message that holds no data value and no secret. main() prints it after
    "ERROR: " and exits with status 1."""


# ---------------------------------------------------------------------------
# The environment: who we connect as
# ---------------------------------------------------------------------------

def _read_password(env: dict, file_var: str, password_var: str) -> str:
    """The password from the file named by `file_var`, else from `password_var`. The file wins when both are
    set, which is how a stale file silently beats a corrected variable, so the driver says so. An error names
    the source that was used and never shows the password."""
    if env.get(file_var):
        if password_var in env:
            print(f"{password_var} is set as well and is ignored: {file_var} wins")
        try:
            with open(env[file_var], encoding="utf-8") as f:
                return f.readline().rstrip("\r\n")
        except OSError as error:
            raise DriverError(f"cannot read {file_var}: {error.strerror}; fix the path in {file_var}, or "
                              f"unset it to use {password_var}") from None
    if password_var in env:
        return env[password_var]
    raise DriverError(f"set {file_var} (a file holding the password) or {password_var} in the environment")


def _connection_settings(env: dict, args) -> dict:
    """The loader user's connection: {host, user, password, port, secure}."""
    missing = [name for name in ("CH_HOST", "CH_USER") if not env.get(name)]
    if missing:
        raise DriverError(f"set {' and '.join(missing)} in the environment")
    password = _read_password(env, "CH_PASSWORD_FILE", "CH_PASSWORD")
    return {"host": env["CH_HOST"], "user": env["CH_USER"], "password": password,
            "port": args.port, "secure": not args.no_secure}


def _delete_settings(env: dict, settings: dict) -> dict:
    """The connection of the separate user that may delete (--overlap replace --delete). The loader user
    never gets delete rights, so this user and its password come from their own variables."""
    if not env.get("CH_DELETE_USER"):
        raise DriverError("set CH_DELETE_USER in the environment (the user an admin created for the delete)")
    if env["CH_DELETE_USER"] == settings["user"]:
        raise DriverError("CH_DELETE_USER is the same as CH_USER; the loader user must not hold delete rights, "
                          "so the delete needs its own user")
    password = _read_password(env, "CH_DELETE_PASSWORD_FILE", "CH_DELETE_PASSWORD")
    return {**settings, "user": env["CH_DELETE_USER"], "password": password}


def _child_env() -> dict:
    """The environment of the programs this driver starts, without any password: the loader gets the loader
    password explicitly (see _run_loader), and the converter needs none."""
    return {name: value for name, value in os.environ.items() if name not in SECRET_ENVIRONMENT_VARIABLES}


# ---------------------------------------------------------------------------
# Talking to ClickHouse
# ---------------------------------------------------------------------------

def _matches(text: str, needles: tuple) -> bool:
    return any(needle in text for needle in needles)


def _error_summary(text: str) -> str:
    """What may be shown of a failure. A failed connection is shown as it is (host and network reason). A
    ClickHouse error is shown as its code and name plus the rest of its message only as a mask, because the
    message can quote the row that failed."""
    if text.startswith(CONNECTION_FAILURE_PREFIXES):
        return text
    code = re.search(r"Code: (\d+)\. DB::Exception", text)
    first_line = text.strip().splitlines()[0] if text.strip() else ""
    name = re.search(r"\(([A-Z_0-9]+)\)\s*(?:\(version|$)", first_line)
    shown = f"ClickHouse error {code.group(1)}" if code else "error"
    if name:
        shown += f" ({name.group(1)})"
    return f"{shown}; message shape {mask(text, ERROR_MASK_LIMIT_CHARS)}"


def _query(conn, sql: str) -> str:
    """Run one statement in DATABASE and return its stripped answer. Any failure becomes a DriverError that
    shows only _error_summary, never the raw text."""
    try:
        return conn.query(sql, DATABASE).strip()
    except RuntimeError as error:
        raise DriverError(_error_summary(str(error))) from None


def _count_rows(conn, table: str, upto_ms: Optional[int] = None) -> int:
    """The table's row count; with `upto_ms` only the rows whose event time is at or before it (event tables)."""
    where = ""
    if upto_ms is not None:
        where = f" WHERE metadata_occurredAt <= {int(upto_ms)}"
    return int(_query(conn, f"SELECT count() FROM {DATABASE}.{table}{where}"))


def preflight(conn, tables) -> dict:
    """Connect, then check every target table exists and is readable by this user. Returns
    {table: current row count}. Sends no insert."""
    try:
        version, user = _query(conn, "SELECT version(), currentUser()").split("\t")
    except ValueError:
        raise DriverError("unexpected answer to SELECT version(), currentUser(); is CH_HOST a ClickHouse "
                          "server and --port its HTTP(S) port?") from None
    print(f"connected to {conn.host}:{conn.port} as {user}, ClickHouse {version}")
    counts = {}
    for table in tables:
        try:
            counts[table] = int(conn.query(f"SELECT count() FROM {DATABASE}.{table}", DATABASE).strip())
        except RuntimeError as error:
            text = str(error)
            if _matches(text, CLICKHOUSE_UNKNOWN_TABLE):
                raise DriverError(f"table {DATABASE}.{table} does not exist; apply the migrations first "
                                  "(see Prerequisites in snowflake_load/README.md)") from None
            if _matches(text, CLICKHOUSE_ACCESS_DENIED):
                raise DriverError(f"user {user} cannot SELECT from {DATABASE}.{table}; an admin must grant "
                                  f"INSERT, SELECT on it") from None
            raise DriverError(f"cannot read the row count of {DATABASE}.{table}: {_error_summary(text)}") from None
    return counts


def _read_schema_file() -> dict:
    """{table: [{"name", "type"}]} from bronze_schema.json, the file the converter writes against."""
    try:
        with open(SCHEMA_FILE, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as error:
        raise DriverError(f"cannot read {SCHEMA_FILE}: {type(error).__name__}; restore it from the repository "
                          "or regenerate it with dump_bronze_schema.py") from None


def _server_columns(conn, table: str, user: str) -> list:
    """[{"name", "type"}] of the table as the server reports them to this user. system.columns lists only
    the columns of tables the user may access, so an empty answer for a table the preflight just counted
    means the user lacks the privilege to see its columns; that is said, not left to look like a mismatch."""
    try:
        columns = dump_bronze_schema.parse_columns(
            conn.query(dump_bronze_schema.columns_sql(DATABASE, table), DATABASE))
    except RuntimeError as error:
        if not _matches(str(error), CLICKHOUSE_ACCESS_DENIED):
            raise DriverError(f"cannot read the columns of {DATABASE}.{table}: {_error_summary(str(error))}") from None
        columns = []
    if not columns:
        raise DriverError(f"user {user} cannot read the columns of {DATABASE}.{table} from system.columns, which "
                          f"shows a user only the tables it may access; ask an admin to grant SHOW COLUMNS "
                          f"(or SELECT, which includes it) on {DATABASE}.{table}")
    return columns


def _schema_differences(table: str, file_columns: list, server_columns: list) -> tuple:
    """(offending, unknown): offending is ["name: server <type>, file <type>"] for each column of the file that
    the server lacks or holds with another type; unknown is the names of the server's columns the file lacks."""
    server = {c["name"]: c["type"] for c in server_columns}
    known = {c["name"] for c in file_columns}
    offending = [f"{c['name']}: server {server.get(c['name'], 'missing')}, file {c['type']}"
                 for c in file_columns if server.get(c["name"]) != c["type"]]
    return offending, [c["name"] for c in server_columns if c["name"] not in known]


def _schema_mismatch_message(problems: dict) -> str:
    """The refusal for {table: [offending column text]}: names, types and counts only, never a value."""
    parts = []
    for table, offending in problems.items():
        shown = "; ".join(offending[:SCHEMA_MISMATCHES_SHOWN])
        more = len(offending) - SCHEMA_MISMATCHES_SHOWN
        parts.append(f"{DATABASE}.{table} ({len(offending)} column(s)): {shown}"
                     + (f"; and {more} more" if more > 0 else ""))
    return ("the server's tables do not match bronze_schema.json, which the conversion writes against, so "
            "the load would fail on its first insert. " + " | ".join(parts) + ". An admin must apply the "
            "migrations of this repository's checkout to the host. If this checkout is older than the host, "
            "regenerate the schema with dump_bronze_schema.py from the host's migrations and convert again. "
            "Nothing was converted or loaded.")


def check_schema(conn, tables) -> None:
    """Compare the columns the server reports for every target table (read as the loader user) with
    bronze_schema.json, before anything is converted or inserted. A column the file has that the server lacks
    or types differently is a DriverError naming the table and columns; a column only the server has is a
    warning, because the converter does not write it. Runs after preflight, which proved each table exists and
    is readable."""
    schema = _read_schema_file()
    user = _query(conn, "SELECT currentUser()")
    problems = {}
    for table in tables:
        if table not in schema:
            raise DriverError(f"bronze_schema.json has no entry for {DATABASE}.{table}; regenerate it with "
                              "dump_bronze_schema.py")
        offending, unknown = _schema_differences(table, schema[table], _server_columns(conn, table, user))
        if offending:
            problems[table] = offending
        if unknown:
            names = ", ".join(unknown[:SCHEMA_EXTRA_COLUMNS_SHOWN])
            print(f"WARNING: {DATABASE}.{table} has {len(unknown)} column(s) bronze_schema.json does not know "
                  f"({names}{', ...' if len(unknown) > SCHEMA_EXTRA_COLUMNS_SHOWN else ''}); the host is newer "
                  "than this checkout. The conversion does not write them.", file=sys.stderr)
    if problems:
        raise DriverError(_schema_mismatch_message(problems))
    print(f"schema check: {len(tables)} tables match bronze_schema.json")


def table_fingerprint(conn, table: str, upto_ms: Optional[int] = None) -> "fingerprint.Fingerprint":
    """The fingerprint of what the table holds now (up to event time `upto_ms` when given). One scan of the
    table; needs only SELECT."""
    try:
        text = conn.query(fingerprint.query_for(table, upto_ms), DATABASE)
    except RuntimeError as error:
        text = str(error)
        if _matches(text, CLICKHOUSE_ACCESS_DENIED):
            raise DriverError(f"the user cannot run the fingerprint query on {DATABASE}.{table}; "
                              "an admin must grant SELECT on the table") from None
        raise DriverError(f"cannot read the fingerprint of {DATABASE}.{table}: {_error_summary(text)}") from None
    try:
        return fingerprint.parse_clickhouse_row(table, text)
    except ValueError as error:
        raise DriverError(f"unexpected answer to the fingerprint query on {DATABASE}.{table}: {error}") from None


def earliest_event(conn, table: str) -> Optional[int]:
    """The earliest metadata_occurredAt in epoch milliseconds, or None for an empty table. The count is read
    too because min() of an empty table is 0 in ClickHouse, which would read as 1970."""
    try:
        count, earliest = _query(conn, f"SELECT count(), min(metadata_occurredAt) FROM {DATABASE}.{table}").split("\t")
        return int(earliest) if int(count) else None
    except ValueError:
        raise DriverError(f"unexpected answer to the earliest-event query on {DATABASE}.{table}; "
                          "is the table one of the Bronze event tables?") from None


def rows_in_window(conn, table: str, window: "Window") -> int:
    return int(_query(conn, f"SELECT count() FROM {DATABASE}.{table} WHERE {window.predicate()}"))


# ---------------------------------------------------------------------------
# The conversion and its report
# ---------------------------------------------------------------------------

def convert_extract(args, work_dir: str, limit_rows: Optional[int], window: "Window" = None,
                    cuts_path: Optional[str] = None) -> list:
    """Run the converter as a child process into `work_dir` and return its report. The child prints its own
    report and warnings straight to this terminal. Raises DriverError when it fails; nothing was loaded."""
    command = [sys.executable, os.path.join(HERE, "convert_snowflake_extract.py"), "--input-dir", args.input_dir,
               "--output-dir", work_dir, "--jobs", str(args.jobs)]
    if limit_rows:
        command += ["--limit-rows", str(limit_rows)]
    for flag, names in (("--include", args.include), ("--exclude", args.exclude)):
        if names:
            command += [flag, *names]
    if args.all_config:
        command.append("--all-config")
    if window is not None and window.from_text is not None:
        command += ["--from", window.from_text]
    if window is not None and window.until_text is not None:
        command += ["--until", window.until_text]
    if cuts_path:
        command += ["--cuts-file", cuts_path]
    result = subprocess.run(command, env=_child_env())
    if result.returncode != 0:
        raise DriverError("the conversion failed (see its message above); nothing was loaded")
    return _read_report(work_dir)


def _read_report(work_dir: str) -> list:
    """The converter's conversion-report.json of `work_dir`: one entry per converted file."""
    path = os.path.join(work_dir, REPORT_FILE)
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as error:
        raise DriverError(f"cannot read {path}: {error}; convert first (leave out --reuse-converted)") from None


def expected_rows(report: list) -> dict:
    """{Bronze table: rows written across its variant files}, leaving out the IDV table, which lives in
    another database and is not loaded by this driver."""
    totals = {}
    for entry in report:
        if entry["table"] == IDV_TABLE:
            continue
        totals[entry["table"]] = totals.get(entry["table"], 0) + entry["rows_written"]
    return totals


def expected_fingerprints(report: list) -> dict:
    """{Bronze table: the fingerprint of the source rows written across its variant files}, read from the
    conversion report. A report made before fingerprints existed is refused rather than loaded unchecked."""
    parts = {}
    for entry in report:
        if entry["table"] == IDV_TABLE:
            continue
        file_name = os.path.basename(entry["path"])
        if not entry.get("fingerprint"):
            raise DriverError(f"{file_name} has no fingerprint in the conversion report; "
                              "convert again (leave out --reuse-converted)")
        try:
            parts.setdefault(entry["table"], []).append(fingerprint.Fingerprint.from_dict(entry["fingerprint"]))
        except (KeyError, ValueError) as error:
            raise DriverError(f"the fingerprint of {file_name} in the conversion report is "
                              f"unreadable ({error}); convert again") from None
    return {table: fingerprint.sum_of(fps) for table, fps in parts.items()}


def _refuse_files_the_conversion_did_not_write(work_dir: str, report: list) -> None:
    """The loader loads every .csv.gz in the directory, so a file left by an earlier run would be loaded as
    well. Refuse a directory that holds one."""
    converted = {os.path.basename(entry["path"]) for entry in report}
    stale = sorted(name for name in os.listdir(work_dir) if name.endswith(CONVERTED_SUFFIX) and name not in converted)
    if stale:
        raise DriverError(f"{work_dir} holds converted files that this conversion did not write ({stale}); "
                          "the loader would load them too. Use an empty --work-dir.")


def read_conversion(report: list, work_dir: str) -> tuple:
    """(rows expected per table, fingerprint expected per table) from the report, after checking that the
    work directory holds nothing the report does not list."""
    expected = expected_rows(report)
    expected_fp = expected_fingerprints(report)
    _refuse_files_the_conversion_did_not_write(work_dir, report)
    return expected, expected_fp


def _narrow_to_requested_tables(requested, available) -> list:
    """`available` limited to the tables named by --tables (all of them when it is not given). A name that is
    not among them is an error: it would otherwise be skipped silently."""
    if not requested:
        return list(available)
    unknown = sorted(set(requested) - set(available))
    if unknown:
        raise DriverError(f"--tables names {unknown}, which are not converted; converted: {sorted(available)}. "
                          "Name only converted tables (a table that is off by default needs --include).")
    return [table for table in available if table in requested]


def ordered(tables) -> list:
    """The tables in LOAD_ORDER; any table not listed there comes last, alphabetically."""
    return [t for t in LOAD_ORDER if t in tables] + sorted(t for t in tables if t not in LOAD_ORDER)


def _progress_label(position: int, total: int, table: str) -> str:
    """'[4/7] activity_events': the prefix of every progress line of a table."""
    return f"[{position}/{total}] {table}"


# ---------------------------------------------------------------------------
# The event-time window and the overlap options
#
# Units and boundaries, which must agree everywhere:
#   * The window is [from, until], both ends inclusive.
#   * Event times are compared as epoch MILLISECONDS (metadata_occurredAt is Int64 milliseconds).
#   * --from and --until are whole-second timestamps, the form the exporter's own --until takes, so a
#     window is the same text on the exporter's command line and here.
#   * The converter keeps a row with `from_ms <= t_ms <= until_ms`; the delete and the counts use
#     `metadata_occurredAt >= from_ms AND metadata_occurredAt <= until_ms`. Both sides must stay identical:
#     if the converter kept a wider set than the delete removed, the load would duplicate rows; if it kept
#     a narrower one, the delete would remove rows nothing replaces. Window.predicate() is the only place
#     the SQL form is written.
# ---------------------------------------------------------------------------

class Window:
    """The event-time window [from, until], both ends inclusive, in UTC at millisecond precision. Either end
    may be open (only --overlap skip and a plain --from/--until load allow that)."""

    def __init__(self, from_text: Optional[str], until_text: Optional[str]):
        self.from_text, self.until_text = from_text, until_text
        try:
            self.from_ms, self.until_ms = converter.window_bounds(from_text, until_text)
        except converter.ConversionError as error:
            raise DriverError(str(error)) from None

    @property
    def given(self) -> bool:
        return self.from_text is not None or self.until_text is not None

    def describe(self) -> str:
        return f"from {self.from_text or 'the start'} until {self.until_text or 'the end'}"

    def predicate(self) -> str:
        """The SQL condition on metadata_occurredAt for this window; '1' (always true) when both ends are open."""
        parts = [f"metadata_occurredAt >= {self.from_ms}"] if self.from_ms is not None else []
        parts += [f"metadata_occurredAt <= {self.until_ms}"] if self.until_ms is not None else []
        return " AND ".join(parts) or "1"


def _refuse_replace_only_flags(args) -> None:
    for flag, used in (("--delete", args.delete),
                       ("--allow-empty-replacement", args.allow_empty_replacement)):
        if used:
            raise DriverError(f"{flag} is only for --overlap replace")


def _check_delete_flags(args) -> None:
    """--delete is the go-ahead for the whole run, so it may not be a dry run or a trial."""
    if args.dry_run or args.limit_rows:
        raise DriverError("--delete cannot be combined with --dry-run or --limit-rows (a dry run and a trial "
                          "never delete); leave them out for the real run")


def check_options(args, now_ms: Optional[int] = None) -> Window:
    """Check the overlap options before anything is read or connected. Returns the window. `now_ms` is a
    parameter so a test can fix the clock."""
    window = Window(args.from_ts, args.until)
    if args.checks_up_to_extract_end and (args.overlap or window.from_text or window.until_text):
        raise DriverError("--checks-up-to-extract-end is only for a plain load; leave out --overlap, --from "
                          "and --until")
    if args.overlap != OVERLAP_REPLACE:
        _refuse_replace_only_flags(args)
        return window
    if window.from_text is None or window.until_text is None:
        raise DriverError("--overlap replace needs both --from and --until")
    if window.until_ms > (int(time.time() * 1000) if now_ms is None else now_ms):
        raise DriverError("--until is in the future; ClickHouse is still receiving events in that window, "
                          "and a delete would remove events the extract cannot hold. Use an --until that "
                          "has passed.")
    if args.delete:
        _check_delete_flags(args)
    return window


def _selected_tables(args) -> list:
    """The Bronze tables the converter will write for these options (before --tables narrows them)."""
    try:
        mapping, _ = converter.load_config(os.path.join(HERE, "snowflake_extract_mapping.json"),
                                           os.path.join(HERE, "bronze_schema.json"))
        chosen = converter.select_tasks(mapping, args.include, args.exclude, False)
    except converter.ConversionError as error:
        raise DriverError(str(error)) from None
    return sorted({entry["bronze_table"] if kind == "event" else entry["table"] for kind, entry in chosen})


# ---------------------------------------------------------------------------
# What the preflight learns about ClickHouse, and how a reused conversion is checked against it
# ---------------------------------------------------------------------------

@dataclass
class ServerState:
    """What ClickHouse held when the preflight ran, before anything was converted, deleted or loaded."""
    rows_now: dict                                    # {table: row count}, every target table
    skip_cuts_ms: dict = field(default_factory=dict)  # {event table: earliest event in ms}; skip mode; none for an empty table
    rows_in_window: dict = field(default_factory=dict)  # {event table: rows inside the window}; every mode but skip


def check_report_window(report: list, window: Window, overlap: Optional[str], cuts: dict, tables: list,
                        work_dir: str) -> None:
    """--reuse-converted: refuse files made for another window, or with a skip cut the table has since
    outgrown. `cuts` are the cuts derived from ClickHouse just now."""
    for entry in report:
        if entry["table"] in (LOCATIONS, IDV_TABLE):
            continue
        recorded = entry.get("window") or {}
        if (recorded.get("from"), recorded.get("until")) != (window.from_text, window.until_text):
            was = Window(recorded.get("from"), recorded.get("until")).describe() if recorded else "no window"
            raise DriverError(f"the converted files in {work_dir} were made for {was}, not the requested window "
                              f"({window.describe() if window.given else 'no window'}); convert again (leave "
                              "out --reuse-converted)")
        if entry["table"] not in tables:
            continue
        recorded_cut = entry.get("cut_before")
        if overlap != OVERLAP_SKIP:
            if recorded_cut:
                raise DriverError(f"{os.path.basename(entry['path'])} was converted with a skip cut; convert again "
                                  "(leave out --reuse-converted) or use --overlap skip")
            continue
        earliest_now_ms = cuts.get(entry["table"])
        if earliest_now_ms is None:
            continue
        if recorded_cut is None:
            raise DriverError(f"{entry['table']}: it was empty when the files were converted and holds rows now; the "
                              "converted rows may duplicate them. Convert again (leave out --reuse-converted)")
        if earliest_now_ms < converter.parse_cut(recorded_cut, "the recorded cut"):
            raise DriverError(f"{entry['table']}: the earliest event in ClickHouse is now older than the cut the "
                              f"conversion used ({recorded_cut}); rows arrived or were loaded since. The conversion is "
                              "stale: convert again (leave out --reuse-converted)")


# ---------------------------------------------------------------------------
# The plans that are printed before anything is sent
# ---------------------------------------------------------------------------

def print_plan(report: list, expected: dict, rows_now: dict) -> None:
    """One line per table: converted files, their size, rows to load, rows the table holds now; then, if any
    file skipped rows of another variant, the same WARNING the converter printed (so a reused conversion
    shows it too)."""
    print(f"\n{'table':<30} {'files':>5} {'size MB':>9} {'rows to load':>14} {'rows now':>12}")
    for table in ordered(expected):
        files = [entry for entry in report if entry["table"] == table]
        size_mb = sum(os.path.getsize(f["path"]) for f in files if os.path.exists(f["path"])) / BYTES_PER_MB
        print(f"{table:<30} {len(files):>5} {size_mb:>9.1f} {expected[table]:>14,} {rows_now[table]:>12,}")
    print(f"{'TOTAL':<30} {'':>5} {'':>9} {sum(expected.values()):>14,}")
    for line in converter.other_variant_warning_lines(report):
        print(line)


def _rows_by_table(report: list, key: str) -> dict:
    totals = {}
    for entry in report:
        if entry["table"] != IDV_TABLE:
            totals[entry["table"]] = totals.get(entry["table"], 0) + entry.get(key, 0)
    return totals


def print_skip_plan(window: Window, tables: list, state: ServerState, expected: dict, report: list) -> None:
    left_out = _rows_by_table(report, "rows_outside_window")
    print(f"\noverlap: skip (nothing is deleted); event-time window {window.describe()}")
    print(f"{'table':<30} {'rows now':>12} {'cut: earliest event now':>26} {'rows to import':>15} {'rows left out':>14}")
    for table in tables:
        if table == LOCATIONS:
            continue
        cut = converter.format_ms(state.skip_cuts_ms[table]) if table in state.skip_cuts_ms else "none (empty)"
        print(f"{table:<30} {state.rows_now[table]:>12,} {cut:>26} {expected[table]:>15,} {left_out.get(table, 0):>14,}")
    print("rows left out: outside the window, or at or after the cut (ClickHouse already holds those)")


def print_replace_plan(settings: dict, window: Window, tables: list, state: ServerState, expected: dict) -> None:
    in_window = state.rows_in_window
    print(f"\noverlap: replace; host {settings['host']}:{settings['port']}, database {DATABASE}")
    print(f"window (UTC, both ends inclusive, millisecond precision): {window.from_text} to {window.until_text}")
    print(f"{'table':<30} {'ClickHouse rows in the window':>30} {'Snowflake rows that replace them':>34}")
    events = [table for table in tables if table != LOCATIONS]
    for table in events:
        print(f"{table:<30} {in_window[table]:>30,} {expected[table]:>34,}")
    for table in events:
        if expected[table] and in_window[table] > DELETE_RATIO_WARNING * expected[table]:
            print(f"WARNING: {table}: {in_window[table]:,} rows would be deleted but only {expected[table]:,} "
                  f"replace them (more than {DELETE_RATIO_WARNING}x). Check the window and the files.")
        if not expected[table] and in_window[table]:
            print(f"WARNING: {table}: {in_window[table]:,} rows would be deleted and the extract holds no row "
                  "in the window to replace them.")
    if LOCATIONS in tables:
        print(f"{LOCATIONS}: has no event time; it is not part of the window and is loaded only if empty")


def print_window_counts(window: Window, events: list, state: ServerState) -> None:
    """The plan of a plain --from/--until load: how many rows ClickHouse already holds inside the window."""
    print(f"\nwindow {window.describe()} (UTC, both ends inclusive)")
    for table in events:
        print(f"{table}: {state.rows_in_window[table]:,} rows in ClickHouse inside the window")


# ---------------------------------------------------------------------------
# Safety invariants of the delete path
#
# --overlap replace --delete removes rows from a shared ClickHouse host and cannot be undone. Every guard
# below must hold before the first delete; none of them may be loosened without its test changing too.
# Guard                                     Enforced in                           Proven by (test_overlap.py)
#  1. every replace flag is replace-only     check_options                         test_option_misuse_is_refused_before_anything_is_read_or_connected
#     (--delete, --allow-empty-replacement)  (_refuse_replace_only_flags)
#  2. --from and --until are both given      check_options                         test_option_misuse_is_refused_before_anything_is_read_or_connected
#  3. --until is not in the future           check_options                         test_option_misuse_is_refused_before_anything_is_read_or_connected
#  4. --delete is never a dry run or a      check_options (_check_delete_flags)   test_delete_is_refused_with_a_dry_run_or_a_trial
#     trial
#  5. only the six EVENT_TABLES are touched  _refuse_tables_outside_the_event_     test_only_the_six_event_tables_can_ever_be_deleted_from
#                                            tables, check_delete_grants,
#                                            delete_window (each checks again; the
#                                            table name comes from EVENT_TABLES)
#  6. the delete is a different user, with   _delete_settings (run before any       test_replace_refuses_to_start_without_a_distinct_delete_user,
#     ALTER DELETE only; --delete without    connection is opened), and the        test_delete_without_the_delete_user_is_refused_before_anything_is_read,
#     that user is refused up front          grants on the server                  test_the_loader_user_cannot_delete_and_the_delete_user_can
#  7. a table whose replacement has no row   _refuse_empty_replacements            test_replace_refuses_a_table_with_no_replacement_rows_before_any_delete
#     is refused for the whole run, unless
#     --allow-empty-replacement
#  8. the delete user's ALTER DELETE grant   check_delete_grants, run before the   test_a_delete_user_without_the_privilege_is_found_before_any_delete
#     is checked on every table first        first delete of any table
#  9. after each delete the window must be   delete_window                         test_a_delete_that_leaves_rows_in_the_window_stops_before_the_load
#     empty, read as the loader user, or
#     nothing is loaded
# 10. the run without --delete deletes       run_windowed (the "Nothing was        test_the_replace_dry_run_prints_counts_and_the_real_command_and_deletes_nothing
#     and loads nothing; it prints the       deleted" stop)
#     counts and the command to run
# 11. rows the extract replaces are loaded   load_table, with `recovery` text      test_a_failure_between_the_delete_and_the_load_is_recovered_by_running_the_same_command_again
#     only after the delete; a failure in    (_replace_recovery): the delete is
#     between is recovered by rerunning      idempotent, so the same command heals
#
# Not enforced by code: reading back the dry-run counts and getting the owner's explicit go before adding
# --delete is a procedural rule of the runbook (README, "Running this with Claude Code"). --delete is the
# go-ahead for the whole run, so there is no --yes or typed confirmation in replace mode.
#
# Why mutations_sync = 2: ALTER TABLE ... DELETE is a mutation, which ClickHouse applies in the background
# after the statement returns. With mutations_sync = 2 the request waits until every replica has finished
# it, so the empty-window check that follows sees the final state, and the load never starts while the
# delete is still in flight.
#
# Why the loader and the delete user are different users: the loader user is created for the run with
# INSERT and SELECT only, so a mistake or a leaked loader password cannot delete anything. The delete
# user holds only ALTER DELETE on the six tables (no SELECT, no INSERT), exists only for the run, and its
# password has its own variables so it is never in the loader's environment.
# ---------------------------------------------------------------------------

def _refuse_tables_outside_the_event_tables(events: list) -> None:
    other = [table for table in events if table not in EVENT_TABLES]
    if other:
        raise DriverError(f"--overlap replace deletes only from {list(EVENT_TABLES)}; {other} would be "
                          "converted as well. Leave them out (--exclude, or --tables).")


def _refuse_empty_replacements(args, tables: list, state: ServerState, expected: dict) -> None:
    """A table the window would be emptied of, with no row of the extract to put back, is almost always a wrong
    window or the wrong files: refuse the whole run before any table is deleted from."""
    empty = [t for t in tables if t != LOCATIONS and not expected[t] and state.rows_in_window[t]]
    if empty and not args.allow_empty_replacement:
        raise DriverError(
            f"{', '.join(empty)}: the extract holds no row in the window to replace what ClickHouse has there "
            "(a wrong window or the wrong files?). Nothing was deleted. If deleting without a replacement is "
            "really intended, say so with --allow-empty-replacement.")


def check_delete_grants(delete_conn, tables: list) -> str:
    """Connect as the delete user and check it may ALTER DELETE on each table, before anything is deleted.
    Returns the delete user's name. CHECK GRANT answers 1 when the current user holds the privilege."""
    user = _query(delete_conn, "SELECT currentUser()")
    for table in tables:
        if table not in EVENT_TABLES:
            raise DriverError(f"{table} is not one of the event tables a replace may delete from; nothing was "
                              "deleted (an internal safeguard: report this)")
        if _query(delete_conn, f"CHECK GRANT ALTER DELETE ON {DATABASE}.{table}") != "1":
            raise DriverError(f"the delete user {user} lacks ALTER DELETE on {DATABASE}.{table}; an admin must "
                              f"GRANT ALTER DELETE ON {DATABASE}.{table} TO {user}")
    return user


def delete_window(conn, delete_conn, table: str, window: Window, user: str, label: Optional[str] = None) -> int:
    """Delete the rows of `table` inside the window as the delete user, wait for it, and check with the
    loader's connection that none is left. Returns the rows deleted. Never deletes outside `window`, and
    the table is only ever one of EVENT_TABLES. `label` is the progress prefix, e.g. '[3/7] activity_events'."""
    label = label or table
    if table not in EVENT_TABLES:
        raise DriverError(f"{table} is not one of the event tables a replace may delete from; nothing was "
                          "deleted (an internal safeguard: report this)")
    found = rows_in_window(conn, table, window)
    if not found:
        print(f"{label}: no row in the window; nothing to delete")
        return 0
    print(f"{label}: deleting {found:,} rows in the window as {user}")
    statement = (f"ALTER TABLE {DATABASE}.{table} DELETE WHERE {window.predicate()} "
                 f"SETTINGS {WAIT_FOR_MUTATION_SETTING}")
    try:
        delete_conn.query(statement, DATABASE)
    except RuntimeError as error:
        text = str(error)
        if _matches(text, CLICKHOUSE_ACCESS_DENIED):
            raise DriverError(f"the delete user {user} may not ALTER DELETE on {DATABASE}.{table}; an admin must "
                              f"GRANT ALTER DELETE ON {DATABASE}.{table} TO {user}") from None
        raise DriverError(f"the delete on {DATABASE}.{table} failed: {_error_summary(text)}. Run the same command "
                          f"again for this table (--tables {table}); the delete can be repeated.") from None
    left = rows_in_window(conn, table, window)
    if left:
        raise DriverError(f"{table}: {left:,} rows are still inside the window after the delete. Stopped; nothing "
                          f"was loaded for this table. Run the same command again for this table (--tables {table}); "
                          "if it stops the same way, check SELECT * FROM system.mutations WHERE NOT is_done.")
    print(f"{label}: deleted {found:,} rows; none is left in the window")
    return found


@dataclass
class DeleteAccess:
    """The delete user's connection and name, ready for the first delete."""
    conn: object
    user: str


def _connect_for_delete(args, delete_settings: dict, tables: list, state: ServerState,
                        expected: dict, events: list) -> DeleteAccess:
    """Guards 7 and 8: refuse a table with no replacement, then connect as the delete user and check its
    grants on every event table, all before the first delete."""
    _refuse_empty_replacements(args, tables, state, expected)
    delete_conn = load_clickhouse.Connection(delete_settings["host"], delete_settings["port"],
                                             delete_settings["user"], delete_settings["password"],
                                             delete_settings["secure"], timeout=DELETE_TIMEOUT_SECONDS)
    user = check_delete_grants(delete_conn, events)
    print(f"\nthe delete user is {user}; it may ALTER DELETE on the {len(events)} tables above")
    return DeleteAccess(delete_conn, user)


# ---------------------------------------------------------------------------
# Recovery advice shown with a failed load, and the skip-load marker
# ---------------------------------------------------------------------------

def _replace_recovery(table: str) -> str:
    return (f"The window is empty of the old rows and holds some or all of the new ones. Run the same command "
            f"again for this table (--tables {table}): the delete is repeated, then the window is loaded again.")


def _skip_recovery(table: str, cut_ms: Optional[int], marker: str) -> str:
    """What an admin must do after a failed skip load. Every row the run added is older than the cut (that is
    what skip loads), and nothing older than the cut was in the table before, so deleting `< cut` removes
    exactly this run's rows. With no cut the table was empty, so TRUNCATE does the same."""
    if cut_ms is None:
        removal = f"TRUNCATE TABLE {DATABASE}.{table} (it was empty before this run)"
    else:
        removal = (f"remove the rows this run added with ALTER TABLE {DATABASE}.{table} DELETE WHERE "
                   f"metadata_occurredAt < {cut_ms} (nothing older than {converter.format_ms(cut_ms)} was in the "
                   "table before this run)")
    return (f"Do not rerun yet: an admin must {removal}. Then delete {marker} and rerun with --tables {table}; "
            "the cut is derived again.")


def _write_marker(path: str, table: str, cut_ms: Optional[int]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"table": table, "cut": converter.format_ms(cut_ms) if cut_ms is not None else None}, f)


def _refuse_unfinished_skip_load(args) -> None:
    marker = os.path.join(args.work_dir, IN_PROGRESS_FILE)
    if args.overlap == OVERLAP_SKIP and os.path.exists(marker):
        raise DriverError(f"{marker} exists: an earlier skip load did not finish and its table may hold partial "
                          "rows. An admin must clean that table (the earlier error message says how), then "
                          "delete that file.")


# ---------------------------------------------------------------------------
# Loading one table
# ---------------------------------------------------------------------------

def _run_loader(settings: dict, work_dir: str, table: str, dry_run: bool) -> subprocess.CompletedProcess:
    """Run common/load_clickhouse.py for one table of `work_dir`, capturing its output."""
    command = [sys.executable, os.path.join(COMMON, "load_clickhouse.py"), "--host", settings["host"],
               "--port", str(settings["port"]), "--user", settings["user"], "--database", DATABASE,
               "--input-dir", work_dir, "--tables", table]
    if not settings["secure"]:
        command.append("--no-secure")
    if dry_run:
        command.append("--dry-run")
    # The password reaches the loader through the environment it already reads, never through arguments.
    child_env = _child_env()
    child_env["CH_PASSWORD"] = settings["password"]
    return subprocess.run(command, capture_output=True, text=True, env=child_env)


def _insert_table(settings: dict, work_dir: str, table: str, label: str, rows: int,
                  recovery: Optional[str]) -> None:
    """Run the loader for `table` and print its progress. Raises DriverError if it fails; the table may then
    hold some of its rows."""
    print(f"{label}: loading {rows:,} rows")
    result = _run_loader(settings, work_dir, table, dry_run=False)
    # The loader prints file names, event types and row counts. Its error lines can carry ClickHouse's text.
    progress = [line for line in result.stdout.splitlines() if "ERROR" not in line]
    print("\n".join(progress))
    if result.returncode != 0:
        raise DriverError(
            f"loading {table} failed partway: {_error_summary(result.stdout + result.stderr)}\n"
            f"{table} may be partially loaded. " + (recovery or
            f"Do not rerun blindly: an admin must run "
            f"TRUNCATE TABLE {DATABASE}.{table}, then rerun with --tables {table} "
            "(see 'When a load fails' in snowflake_load/README.md)."))


def _count_mismatch_advice(table: str, rows_before: int) -> str:
    """What to tell an admin after a count mismatch. TRUNCATE is only safe when the table was empty before this
    run; after a --allow-nonempty load it would also delete the rows that were already there."""
    if rows_before == 0:
        return f"An admin should TRUNCATE TABLE {DATABASE}.{table} and rerun with --tables {table}."
    return (f"{DATABASE}.{table} held {rows_before:,} rows before this load, so TRUNCATE would remove them too; an "
            f"admin must decide which rows to delete (only the ones this run added) and then rerun with "
            f"--tables {table}.")


def _check_row_count(conn, table: str, label: str, expected: int, rows_before: int, recovery: Optional[str],
                     upto_ms: Optional[int] = None) -> None:
    after = _count_rows(conn, table, upto_ms)
    loaded = after - rows_before
    if loaded != expected:
        bound = ""
        if upto_ms is not None:
            bound = f" (counted up to event time {converter.format_ms(upto_ms)})"
        raise DriverError(
            f"{table}: the conversion wrote {expected:,} rows but {DATABASE}.{table} gained {loaded:,} "
            f"(was {rows_before:,}, now {after:,}){bound}. Stopped; nothing after this table was loaded. " +
            (recovery or _count_mismatch_advice(table, rows_before)))
    print(f"{label}: count checked: {DATABASE}.{table} gained {loaded:,} rows, as converted")


def _check_fingerprint(conn, table: str, label: str, expected_fp, fingerprint_before, rows_before: int,
                       recovery: Optional[str], upto_ms: Optional[int] = None) -> None:
    wrong = fingerprint.differences(expected_fp, fingerprint_before, table_fingerprint(conn, table, upto_ms))
    if wrong:
        names = ", ".join(fingerprint.LABELS[key] for key in wrong)
        if rows_before and not recovery:
            cleanup = (f"{DATABASE}.{table} held rows before this load, so TRUNCATE would remove them too; an "
                       "admin must decide which rows to delete")
        else:
            cleanup = f"An admin should TRUNCATE TABLE {DATABASE}.{table}"
        advice = (f"{recovery} Find the cause first (see 'When the fingerprint differs' in the README)." if recovery
                  else f"{cleanup}, then find the cause before loading again (see 'When the fingerprint differs' "
                       "in the README).")
        raise DriverError(
            f"{table}: the row count matched but the fingerprint of the loaded rows differs from the source "
            f"files in: {names}. The loaded table does not hold what the extract held. Stopped; nothing after "
            f"this table was loaded. {advice}")
    parts = "tenant ids, location ids" if table == LOCATIONS else "event ids, tenant ids, times"
    print(f"{label}: fingerprint matches the source files ({parts})")


def load_table(settings: dict, conn, work_dir: str, table: str, label: str, expected: int, rows_before: int,
               expected_fp, recovery: Optional[str] = None, upto_ms: Optional[int] = None) -> float:
    """Load one table and check its row count, then its fingerprint. Needs the converted files of `table` in
    `work_dir` and `rows_before`, the table's row count just before this load (after a delete, in replace
    mode). Returns the seconds taken. Raises DriverError at the first problem and never loads another table.
    `recovery` replaces the clean-up advice of the failure messages (the overlap modes have their own).
    `upto_ms` (--checks-up-to-extract-end) limits both checks to events at or before that event time, so rows a
    live sink writes during the load are not counted as the loader's; `rows_before` is then counted again here
    with the same limit."""
    started = time.monotonic()
    if upto_ms is not None:
        rows_before = _count_rows(conn, table, upto_ms)
        print(f"{label}: the checks count events up to {converter.format_ms(upto_ms)}, the newest among the "
              "converted rows; newer rows (a live sink) are left out")
    fingerprint_before = table_fingerprint(conn, table, upto_ms)
    _insert_table(settings, work_dir, table, label, expected, recovery)
    _check_row_count(conn, table, label, expected, rows_before, recovery, upto_ms)
    _check_fingerprint(conn, table, label, expected_fp, fingerprint_before, rows_before, recovery, upto_ms)
    return time.monotonic() - started


def _dry_run_checks(settings: dict, conn, work_dir: str, tables: list, expected_fp: dict) -> None:
    """Without sending anything: run the fingerprint query on every table (a missing SELECT shows up here, not
    after the load) and let the loader parse the converted files."""
    for table in tables:
        table_fingerprint(conn, table)
        print(f"{table}: fingerprint query ran; expecting {expected_fp[table].values['count']:,} rows")
        result = _run_loader(settings, work_dir, table, dry_run=True)
        if result.returncode != 0:
            raise DriverError(f"the loader could not read the converted files of {table}: "
                              f"{_error_summary(result.stdout + result.stderr)}")


def _require_yes(args) -> None:
    if not args.yes:
        raise DriverError("this sends real patient data to the server above. Read the plan, then rerun "
                          "with --yes (and --reuse-converted to skip converting again).")


# ---------------------------------------------------------------------------
# The overlap run: --overlap skip | replace, or --from/--until alone
# ---------------------------------------------------------------------------

def _choose_tables(args, reuse: bool, work_dir: str) -> tuple:
    """(tables to handle, in load order; the reused report or None). The tables come from the reused report, or
    from the mapping and --include/--exclude, narrowed by --tables."""
    report = None
    if reuse:
        report = _read_report(work_dir)
        known = sorted({entry["table"] for entry in report} - {IDV_TABLE})
    else:
        known = _selected_tables(args)
    tables = ordered(_narrow_to_requested_tables(args.tables, known))
    if args.overlap == OVERLAP_REPLACE:
        _refuse_tables_outside_the_event_tables([t for t in tables if t != LOCATIONS])
    return tables, report


def _survey_server(conn, overlap: Optional[str], window: Window, tables: list, events: list) -> ServerState:
    """The preflight, then what the mode needs to know: skip derives a cut per event table, every other mode
    counts the rows already inside the window."""
    print("\npreflight (no inserts)")
    state = ServerState(rows_now=preflight(conn, tables))
    check_schema(conn, tables)
    if overlap == OVERLAP_SKIP:
        for table in events:
            earliest = earliest_event(conn, table)
            if earliest is not None:
                state.skip_cuts_ms[table] = earliest
    else:
        state.rows_in_window = {table: rows_in_window(conn, table, window) for table in events}
    return state


def _convert_for_window(args, work_dir: str, window: Window, state: ServerState, cuts_dir: str) -> list:
    """Convert the extract for the window, with the skip cuts written to a file the converter reads."""
    cuts_path = None
    if state.skip_cuts_ms:
        cuts_path = os.path.join(cuts_dir, "cuts.json")
        with open(cuts_path, "w", encoding="utf-8") as f:
            json.dump({table: converter.format_ms(ms) for table, ms in state.skip_cuts_ms.items()}, f)
    if args.dry_run:
        print("dry run: converting the whole extract into a temporary directory to count the rows "
              "(deleted when this ends)")
    else:
        print(f"converting the extract into {work_dir}")
    return convert_extract(args, work_dir, args.limit_rows, window, cuts_path)


def _refuse_tables_that_already_hold_rows(args, tables: list, events: list, state: ServerState) -> None:
    """The duplicate guard. Locations has no event time, so a table that holds rows is refused whatever the
    window. Without --overlap, an event table is refused when it already holds rows inside the window it is
    about to receive; rows outside the window are fine."""
    refused = []
    rows_now = state.rows_now
    if rows_now.get(LOCATIONS) and not args.allow_nonempty:
        refused.append(f"{LOCATIONS} ({rows_now[LOCATIONS]:,} rows) already holds rows. It has no event time, so "
                       "the window does not apply: loading again would duplicate them, and the loader user "
                       "cannot TRUNCATE. Leave it out (--exclude locations, or --tables), or if the rows are "
                       "meant to stay, rerun with --allow-nonempty")
    if args.overlap is None:
        refused += [f"{t} ({state.rows_in_window[t]:,} rows inside the window) already holds rows in the window it "
                    "would receive; loading would duplicate them. Use --overlap skip or replace, or "
                    "--allow-nonempty" for t in events if state.rows_in_window[t] and not args.allow_nonempty]
    if refused:
        raise DriverError("; ".join(refused) + ".")


def _load_in_window_mode(args, settings: dict, conn, window: Window, work_dir: str, tables: list,
                         state: ServerState, expected: dict, expected_fp: dict,
                         delete_access: Optional[DeleteAccess]) -> list:
    """Per table, in load order: [replace: delete the window] then load, count check, fingerprint check.
    Returns [(table, rows loaded, seconds)]. Stops at the first failure."""
    marker = os.path.join(work_dir, IN_PROGRESS_FILE)
    results = []
    for position, table in enumerate(tables, 1):
        label = _progress_label(position, len(tables), table)
        print(f"\n== {table}")
        started = time.monotonic()
        is_event_table = table != LOCATIONS
        rows_before, recovery = state.rows_now[table], None
        if is_event_table and args.overlap == OVERLAP_REPLACE:
            delete_window(conn, delete_access.conn, table, window, delete_access.user, label)
            rows_before = _count_rows(conn, table)
            recovery = _replace_recovery(table)
        if is_event_table and args.overlap == OVERLAP_SKIP:
            recovery = _skip_recovery(table, state.skip_cuts_ms.get(table), marker)
        if is_event_table and not expected[table]:
            print(f"{label}: no converted row in the window; nothing to load")
        else:
            skip_marker = is_event_table and args.overlap == OVERLAP_SKIP
            if skip_marker:
                _write_marker(marker, table, state.skip_cuts_ms.get(table))
            load_table(settings, conn, work_dir, table, label, expected[table], rows_before,
                       expected_fp[table], recovery)
            if skip_marker:
                os.unlink(marker)
        results.append((table, expected[table], time.monotonic() - started))
    return results


def _show_the_windowed_plan(args, settings: dict, window: Window, tables: list, events: list, state: ServerState,
                            report: list, expected: dict) -> None:
    """Print the plan of the mode, then refuse what would duplicate rows. Sends and deletes nothing."""
    converted = [entry for entry in report if entry["table"] in expected]
    print_plan(converted, expected, state.rows_now)
    if args.overlap == OVERLAP_SKIP:
        print_skip_plan(window, tables, state, expected, converted)
    elif args.overlap == OVERLAP_REPLACE:
        print_replace_plan(settings, window, tables, state, expected)
    else:
        print_window_counts(window, events, state)
    _refuse_tables_that_already_hold_rows(args, tables, events, state)


def _real_run_command(args) -> str:
    """The command that makes this replace dry run real: the same arguments plus --delete, and
    --reuse-converted because the files were just converted for this window. Passwords are never arguments,
    so none can appear here."""
    given = [arg for arg in getattr(args, "invocation", []) if arg != "--yes"]
    extra = [flag for flag, present in (("--delete", True), ("--reuse-converted", True)) if flag not in given]
    return shlex.join(["python3", os.path.basename(__file__), *given, *extra])


def _stop_before_loading(args, settings: dict, conn, window: Window, work_dir: str, tables: list,
                         expected_fp: dict) -> bool:
    """The three places a windowed run ends without loading: a dry run, a replace without --delete (the
    preview), and a missing --yes outside replace mode (an error). Returns True when the run is over."""
    if args.dry_run:
        _dry_run_checks(settings, conn, work_dir, tables, expected_fp)
        print("\ndry run: the files parse, the preflight and the fingerprint query passed. Nothing was sent "
              "and nothing was deleted.")
        return True
    if args.overlap == OVERLAP_REPLACE and not args.delete:
        print("\nNothing was deleted and nothing was loaded. Read the counts above first; the delete has no "
              "undo. To delete those rows and load the replacement, run:\n\n  "
              f"{_real_run_command(args)}")
        return True
    if args.overlap != OVERLAP_REPLACE:      # in replace mode --delete was the go-ahead, given and checked already
        _require_yes(args)
    return False


def run_windowed(args, settings: dict, delete_settings: Optional[dict], conn, window: Window) -> tuple:
    """The overlap modes (see the flow overview). Returns (results, work_dir) when rows were loaded, else
    (None, None) for a dry run or a replace preview. Deletes nothing unless --delete passed check_options."""
    _refuse_unfinished_skip_load(args)
    with tempfile.TemporaryDirectory(prefix="snowflake-dry-run-") as trial_dir, \
            tempfile.TemporaryDirectory(prefix="snowflake-cuts-") as cuts_dir:
        work_dir = trial_dir if args.dry_run else args.work_dir
        reuse = args.reuse_converted and not args.dry_run
        tables, report = _choose_tables(args, reuse, work_dir)
        events = [t for t in tables if t != LOCATIONS]

        # Skip must survey ClickHouse first (its cuts feed the converter); replace converts first so the
        # replacement exists before anything is deleted. Both surveys are read-only, so one order serves.
        state = _survey_server(conn, args.overlap, window, tables, events)
        if reuse:
            check_report_window(report, window, args.overlap, state.skip_cuts_ms, tables, work_dir)
        else:
            report = _convert_for_window(args, work_dir, window, state, cuts_dir)
        expected, expected_fp = read_conversion(report, work_dir)
        absent = [t for t in tables if t not in expected]
        if absent:
            raise DriverError(f"{absent} were selected but the conversion wrote no file for them; "
                              f"converted: {sorted(expected)}")
        expected = {t: expected[t] for t in tables}

        _show_the_windowed_plan(args, settings, window, tables, events, state, report, expected)
        if _stop_before_loading(args, settings, conn, window, work_dir, tables, expected_fp):
            return None, None
        delete_access = None
        if args.overlap == OVERLAP_REPLACE:
            delete_access = _connect_for_delete(args, delete_settings, tables, state, expected, events)
        print(f"\nloading {len(tables)} tables, one at a time")
        results = _load_in_window_mode(args, settings, conn, window, work_dir, tables, state, expected,
                                       expected_fp, delete_access)
    return results, work_dir


# ---------------------------------------------------------------------------
# The plain run: no --overlap, --from or --until
# ---------------------------------------------------------------------------

def _plain_report(args, work_dir: str) -> list:
    """The report of the files to load: read from the reused work directory, or converted now (a trial of
    DRY_RUN_LIMIT_ROWS rows per file for a dry run without --limit-rows)."""
    if args.reuse_converted and not args.dry_run:
        report = _read_report(work_dir)
        if any(entry.get("window") is not None for entry in report):
            raise DriverError(f"the converted files in {work_dir} were made for an event-time window or with "
                              "skip cuts; give the same --from, --until and --overlap, or convert again "
                              "(leave out --reuse-converted)")
        return report
    print(f"converting the extract into {work_dir}")
    return convert_extract(args, work_dir, args.limit_rows or (DRY_RUN_LIMIT_ROWS if args.dry_run else None))


def _refuse_nonempty_tables(args, tables: list, rows_now: dict) -> None:
    nonempty = [t for t in tables if rows_now[t] and not args.allow_nonempty]
    if nonempty:
        raise DriverError(
            f"{', '.join(f'{t} ({rows_now[t]:,} rows)' for t in nonempty)} already hold rows. Loading again "
            "would duplicate them, and the loader user cannot TRUNCATE. If a previous load of that table "
            "failed partway, an admin must TRUNCATE it first; if the rows are meant to stay, "
            "rerun with --allow-nonempty.")


def run_plain(args, settings: dict, conn) -> Optional[tuple]:
    """Preflight and check the schema, convert, print the plan, then load table by table. The preflight comes
    first so a wrong login or a host whose tables differ from bronze_schema.json fails before a long
    conversion; the rows are counted again after the conversion. Returns (results, work_dir), or None for a
    dry run."""
    with tempfile.TemporaryDirectory(prefix="snowflake-dry-run-") as trial_dir:
        work_dir = trial_dir if args.dry_run else args.work_dir
        # The server is checked before the conversion, which can take hours: a missing table, a missing grant
        # or a schema that disagrees with bronze_schema.json must not be found only afterwards.
        planned, _ = _choose_tables(args, args.reuse_converted and not args.dry_run, work_dir)
        print("\npreflight (no inserts)")
        preflight(conn, planned)
        check_schema(conn, planned)
        report = _plain_report(args, work_dir)
        expected, expected_fp = read_conversion(report, work_dir)
        tables = ordered(_narrow_to_requested_tables(args.tables, expected))
        expected = {t: expected[t] for t in tables}

        # Counted again: the conversion may have taken long enough for the tables to change.
        rows_now = {t: _count_rows(conn, t) for t in tables}
        print_plan([entry for entry in report if entry["table"] in expected], expected, rows_now)
        _refuse_nonempty_tables(args, tables, rows_now)

        if args.dry_run:
            _dry_run_checks(settings, conn, work_dir, tables, expected_fp)
            print("\ndry run: the trial files parse, the preflight and the fingerprint query passed. Nothing was sent.")
            return None
        _require_yes(args)

        print(f"\nloading {len(tables)} tables, one at a time")
        results = []
        for position, table in enumerate(tables, 1):
            print(f"\n== {table}")
            upto_ms = None
            if args.checks_up_to_extract_end and table != LOCATIONS:
                upto_ms = fingerprint.upper_bound_ms(expected_fp[table])
            seconds = load_table(settings, conn, work_dir, table, _progress_label(position, len(tables), table),
                                 expected[table], rows_now[table], expected_fp[table], upto_ms=upto_ms)
            results.append((table, expected[table], seconds))
    return results, work_dir


# ---------------------------------------------------------------------------
# raw_events: the landing events, loaded as they were exported
#
# landing_events.csv (from export_snowflake_extracts.py) already has the columns of patient_secure.raw_events, so it
# is loaded without converting it. It has no event time, so there is no window, overlap or fingerprint. raw_events
# is a ReplacingMergeTree: a message loaded twice becomes one row after a merge, so the checks count per topic
# with FINAL.
# ---------------------------------------------------------------------------

RAW_EVENTS = "raw_events"                     # the ClickHouse table, and the name --tables / --exclude use for it
RAW_EVENTS_FILE = "landing_events.csv"        # the exporter's file for it, in --input-dir
RAW_EVENTS_COLUMNS = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw"]
# What the server's table must have (ingest_ts is filled by its default).
RAW_EVENTS_TABLE_COLUMNS = frozenset(RAW_EVENTS_COLUMNS) | {"ingest_ts"}
RAW_EVENTS_NAMES = (RAW_EVENTS, "landing_events")      # --exclude takes either


@dataclass
class RawEventsPlan:
    """What prepare_raw_events learned, and what the load and its checks need afterwards."""
    path: str           # the exported file
    per_topic: dict     # rows of the file per topic
    total: int          # rows of the file
    before: dict        # rows per topic already in raw_events before the load


def read_raw_events_file(path: str) -> tuple:
    """(rows per topic, total rows) of the exported file. Raises DriverError if the header is wrong or a row is
    short. Keeps only the counts."""
    per_topic = collections.Counter()
    name = os.path.basename(path)
    try:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            # The header must be exactly the raw_events columns, in order: the loader inserts by these names.
            if next(reader, None) != RAW_EVENTS_COLUMNS:
                raise DriverError(f"{name} has the wrong header; expected the columns {RAW_EVENTS_COLUMNS}. Export "
                                  "it with: export_snowflake_extracts.py --table landing_events")
            # One pass over the file: every row must have all five values and a topic; only the counts are kept.
            for number, row in enumerate(reader, start=2):
                if len(row) != len(RAW_EVENTS_COLUMNS) or not row[0]:
                    raise DriverError(f"{name} line {number}: expected {len(RAW_EVENTS_COLUMNS)} values and a topic")
                per_topic[row[0]] += 1
    # A missing file or bad CSV becomes a DriverError that names the file and never quotes a row.
    except OSError as error:
        raise DriverError(f"cannot read {path}: {error.strerror}") from None
    except (csv.Error, UnicodeDecodeError) as error:
        raise DriverError(f"{name} is not a readable CSV ({type(error).__name__})") from None
    return dict(per_topic), sum(per_topic.values())


def _topic_list(topics) -> str:
    """The topics as a quoted SQL list. The names come from the file, so only safe characters are allowed."""
    if not all(repo_guard.TOPIC_NAME.fullmatch(topic) for topic in topics):
        raise DriverError(f"{RAW_EVENTS_FILE} holds a topic name with unexpected characters")
    return ", ".join(f"'{topic}'" for topic in topics)


def raw_events_counts(conn, topics) -> dict:
    """Rows per topic in raw_events (FINAL: copies of one offset count once), for the given topics."""
    text = _query(conn, f"SELECT kafka_topic, count() FROM {DATABASE}.{RAW_EVENTS} FINAL "
                        f"WHERE kafka_topic IN ({_topic_list(topics)}) GROUP BY kafka_topic FORMAT TSV")
    # Each answer line is "<topic><TAB><count>"; a topic with no rows has no line.
    counts = {}
    for line in text.splitlines():
        topic, _, number = line.partition("\t")
        counts[topic] = int(number)
    return counts


def check_raw_events_table(conn) -> None:
    """Raises DriverError unless the server's raw_events has the columns the export loads."""
    names = set(_query(conn, f"SELECT name FROM system.columns WHERE database = '{DATABASE}' "
                             f"AND table = '{RAW_EVENTS}' FORMAT TSV").split())
    # No columns at all means the table is missing or this user may not look at it.
    if not names:
        raise DriverError(f"{DATABASE}.{RAW_EVENTS} has no columns visible to this user: the table does not exist, "
                          "or the user lacks SHOW COLUMNS (or SELECT) on it")
    # The table exists but is not the shape the export fills.
    missing = sorted(RAW_EVENTS_TABLE_COLUMNS - names)
    if missing:
        raise DriverError(f"{DATABASE}.{RAW_EVENTS} lacks the column(s) {missing}")


def _holds_sample(args) -> bool:
    """True when --input-dir is a --limit sample (it has the exporter's marker) and --allow-sample was not given."""
    return os.path.exists(os.path.join(args.input_dir, repo_guard.SAMPLE_MARKER)) and not args.allow_sample


@dataclass
class RawEventsChoice:
    load: bool          # raw_events is loaded in this run
    only: bool          # ... and nothing else is (--tables raw_events alone)
    tables: list        # --tables without raw_events: what the converter and the Bronze load get
    exclude: list       # --exclude without the raw_events names, which the converter does not know
    note: str = ""      # why landing_events.csv is in --input-dir but left out


def choose_raw_events(args, window) -> RawEventsChoice:
    """Decide whether this run loads raw_events. `--tables raw_events` asks for it; a run without --tables loads it
    when landing_events.csv is in --input-dir, unless --exclude names it. Changes nothing in `args`."""
    # Split the raw_events names out of --exclude and --tables: the converter and the Bronze load do not know them.
    excluded = any(name in RAW_EVENTS_NAMES for name in args.exclude)
    exclude = [name for name in args.exclude if name not in RAW_EVENTS_NAMES]
    named = RAW_EVENTS in (args.tables or [])
    tables = [name for name in args.tables if name != RAW_EVENTS] if args.tables else args.tables

    # Asked for by name: load it, unless the options contradict that.
    if named and excluded:
        raise DriverError(f"{RAW_EVENTS} is both in --tables and in --exclude")
    if named and (args.overlap or window.given):
        raise DriverError(f"{RAW_EVENTS} has no event time, so it cannot be loaded with --overlap, --from or --until; "
                          f"load it in a run of its own: --tables {RAW_EVENTS}")
    if named:
        return RawEventsChoice(True, not tables, tables, exclude)

    # Not asked for: load it by default only when the file is there, nothing excludes it and --tables is not given.
    present = bool(args.input_dir) and os.path.exists(os.path.join(args.input_dir, RAW_EVENTS_FILE))
    if not present or excluded or args.tables:
        return RawEventsChoice(False, False, tables, exclude)
    # The file is there but this run cannot take it (a window, or a sample directory): say so instead of loading.
    left_out = f"{RAW_EVENTS_FILE} is in {args.input_dir} but is not loaded: "
    if args.overlap or window.given:
        note = left_out + f"{RAW_EVENTS} has no event time, so it cannot be loaded with --overlap, --from or --until. " \
                          f"Load it on its own: --tables {RAW_EVENTS}"
    elif _holds_sample(args):
        note = left_out + f"the directory holds a sample ({repo_guard.SAMPLE_MARKER}); add --allow-sample to load it"
    else:
        return RawEventsChoice(True, False, tables, exclude)
    return RawEventsChoice(False, False, tables, exclude, note)


def prepare_raw_events(args, conn) -> RawEventsPlan:
    """Check the file and the server's table and print the plan. Runs before any conversion. Sends nothing."""
    # 1. A --limit sample is for trying the pipeline, not for loading, unless --allow-sample says otherwise.
    if _holds_sample(args):
        raise DriverError(f"{args.input_dir} holds a sample ({repo_guard.SAMPLE_MARKER}), not a full export; add "
                          "--allow-sample to load it anyway")
    # 2. Read the file once: the rows per topic are what the load is checked against afterwards.
    path = os.path.join(args.input_dir, RAW_EVENTS_FILE)
    per_topic, total = read_raw_events_file(path)
    if not total:
        raise DriverError(f"{RAW_EVENTS_FILE} has no rows")
    # 3. Look at the server's table: it has the columns, and what it already holds for these topics.
    check_raw_events_table(conn)
    before = raw_events_counts(conn, per_topic)
    # 4. Show the plan: rows in the file and rows already in the table, per topic.
    print(f"\n{RAW_EVENTS_FILE}: {total:,} rows in {len(per_topic)} topic(s) -> {DATABASE}.{RAW_EVENTS}")
    for topic, rows in sorted(per_topic.items()):
        print(f"  {topic}: {rows:,} rows in the file, {before.get(topic, 0):,} already in the table")
    # 5. Rows already there are safe to load over (copies of a message merge), but it is a choice: ask for it.
    if any(before.get(topic) for topic in per_topic) and not args.allow_nonempty:
        raise DriverError("the table already holds rows for some of these topics. Loading again is safe (copies of "
                          "one message merge into one row) but sends every row again; rerun with --allow-nonempty "
                          "if that is intended")
    return RawEventsPlan(path, per_topic, total, before)


def check_raw_events_loaded(plan: RawEventsPlan, after: dict) -> None:
    """Raises DriverError unless each topic holds at least the file's rows, and exactly them when it was empty."""
    # A topic fails when it holds fewer rows than the file, or, if it was empty before, any number but the file's.
    problems = [f"{topic}: the file has {wanted:,} rows, the table held {plan.before.get(topic, 0):,} before and "
                f"holds {after.get(topic, 0):,} now"
                for topic, wanted in sorted(plan.per_topic.items())
                if after.get(topic, 0) < wanted or (not plan.before.get(topic) and after.get(topic, 0) != wanted)]
    if problems:
        raise DriverError("the table does not hold what the file held:\n  " + "\n  ".join(problems))


@contextlib.contextmanager
def _gzipped_copy(plan: RawEventsPlan):
    """A private directory holding the file gzipped under the name common/load_clickhouse.py loads; removed after.
    Level 1: the loader reads it straight back, so speed matters more than size."""
    # common/load_clickhouse.py loads "<table>__<name>.csv.gz" files from a directory; make that from the export.
    with tempfile.TemporaryDirectory(prefix="raw-events-") as work_dir:
        target_path = os.path.join(work_dir, f"{RAW_EVENTS}__landing.csv.gz")
        with open(plan.path, "rb") as source, gzip.open(target_path, "wb", compresslevel=1) as target:
            shutil.copyfileobj(source, target)
        yield work_dir


def dry_run_raw_events(settings: dict, plan: RawEventsPlan) -> None:
    """Let the loader parse the file without sending it."""
    with _gzipped_copy(plan) as work_dir:
        result = _run_loader(settings, work_dir, RAW_EVENTS, dry_run=True)
    if result.returncode != 0:
        raise DriverError(f"the loader could not read {RAW_EVENTS_FILE}: {_error_summary(result.stdout + result.stderr)}")
    print(f"{RAW_EVENTS}: the loader parsed {plan.total:,} rows")


def load_raw_events(settings: dict, conn, plan: RawEventsPlan, position: int, total_tables: int) -> float:
    """Load the file into raw_events and check the per-topic counts. Returns the seconds taken."""
    started = time.monotonic()
    # Insert: the loader sends the file to ClickHouse in chunks; a failure says that a rerun is safe.
    with _gzipped_copy(plan) as work_dir:
        _insert_table(settings, work_dir, RAW_EVENTS, _progress_label(position, total_tables, RAW_EVENTS), plan.total,
                      f"Rerunning is safe (copies of one message merge into one row): rerun with --tables {RAW_EVENTS} "
                      "--allow-nonempty.")
    # Check: count per topic again and compare with the file.
    check_raw_events_loaded(plan, raw_events_counts(conn, plan.per_topic))
    print(f"{RAW_EVENTS}: every topic holds the rows of the file ({plan.total:,} rows)")
    return time.monotonic() - started


def load_raw_events_step(args, settings: dict, conn, plan: RawEventsPlan, results: list) -> None:
    """A dry run only lets the loader parse the file; a real run loads it and adds its row to `results`."""
    if args.dry_run:
        dry_run_raw_events(settings, plan)
        return
    _require_yes(args)
    position = len(results) + 1
    seconds = load_raw_events(settings, conn, plan, position, position)
    results.append((RAW_EVENTS, plan.total, seconds))


# ---------------------------------------------------------------------------
# The command line
# ---------------------------------------------------------------------------

def _print_final(results: list, work_dir: str, deleted: bool = False) -> None:
    print("\nfinal report (counts only)")
    print(f"{'table':<30} {'rows loaded':>14} {'seconds':>9}")
    for table, rows, seconds in results:
        print(f"{table:<30} {rows:>14,} {seconds:>9.1f}")
    print(f"{'TOTAL':<30} {sum(rows for _, rows, _ in results):>14,}")
    which = "the loader user and the delete user" if deleted else "the loader user"
    print(f"\nNext: an admin runs DROP USER on {which}; delete the converted files in "
          f"{work_dir} (they hold real patient data).")


def run(args, env: dict) -> None:
    """Everything after the arguments are parsed. Raises DriverError."""
    window = check_options(args)
    settings = _connection_settings(env, args)
    delete_settings = _delete_settings(env, settings) if args.delete else None
    # Decide first whether raw_events is part of this run.
    raw = choose_raw_events(args, window)
    if raw.note:
        print(raw.note)
    # --input-dir is where landing_events.csv is; without --reuse-converted it is also where the Bronze files are.
    if not args.input_dir:
        if raw.load:
            raise DriverError(f"--input-dir is required to load {RAW_EVENTS} (it holds {RAW_EVENTS_FILE})")
        if not args.reuse_converted:
            raise DriverError("--input-dir is required unless --reuse-converted is given")
    if any(name in args.include for name in CONSENT_SAVE_NAMES):
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)
    conn = load_clickhouse.Connection(settings["host"], settings["port"], settings["user"],
                                      settings["password"], settings["secure"])

    # Check the file and the table now, before any conversion, so a wrong file or a missing grant fails in seconds.
    raw_plan = prepare_raw_events(args, conn) if raw.load else None
    # --tables raw_events on its own: nothing to convert, so load it and finish.
    if raw.only:
        results = []
        load_raw_events_step(args, settings, conn, raw_plan, results)
        if args.dry_run:
            print("\ndry run: the file parses and the table checks passed. Nothing was sent.")
        else:
            _print_final(results, args.input_dir)
        return

    # Every other table goes through the usual run, with the raw_events names taken out of its options.
    bronze_args = argparse.Namespace(**{**vars(args), "tables": raw.tables, "exclude": raw.exclude})
    if args.overlap or window.given:
        outcome = run_windowed(bronze_args, settings, delete_settings, conn, window)
        deleted = args.overlap == OVERLAP_REPLACE
    else:
        outcome = run_plain(bronze_args, settings, conn) or (None, None)
        deleted = False
    results, work_dir = outcome
    # raw_events goes last, after the Bronze tables; on a dry run the Bronze part returned no results.
    if raw_plan is not None:
        load_raw_events_step(args, settings, conn, raw_plan, results)
    if results is not None:
        _print_final(results, work_dir, deleted=deleted)


def _build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description="Convert Snowflake extracts and load them into patient_secure, table by table. "
                    "Connection: CH_HOST, CH_USER and CH_PASSWORD_FILE or CH_PASSWORD in the environment.")
    ap.add_argument("--input-dir", help="directory holding the extract CSVs (not needed with --reuse-converted)")
    ap.add_argument("--work-dir", default=DEFAULT_WORK_DIR,
                    help=f"where converted files go; real patient data, keep it outside the repository (default: {DEFAULT_WORK_DIR})")
    ap.add_argument("--tables", nargs="*", default=None, metavar="TABLE",
                    help="load only these Bronze tables (to resume after an admin has truncated a failed one); "
                         f"{RAW_EVENTS} loads the exported {RAW_EVENTS_FILE} (see the README)")
    ap.add_argument("--yes", action="store_true", help="required for any insert: this sends real patient data")
    ap.add_argument("--dry-run", action="store_true",
                    help="preflight, a trial conversion and a parse of the converted files; sends nothing")
    ap.add_argument("--allow-sample", action="store_true",
                    help=f"load a --limit sample directory (one with {repo_guard.SAMPLE_MARKER}) into {RAW_EVENTS}")
    ap.add_argument("--allow-nonempty", action="store_true",
                    help="load into a table that already has rows (a rerun would duplicate them)")
    ap.add_argument("--checks-up-to-extract-end", action="store_true",
                    help="count rows and compute the fingerprint only up to the newest event time among the converted "
                         "rows, so rows a live Kafka sink writes while the load runs do not fail the checks "
                         "(plain load only)")
    ap.add_argument("--reuse-converted", action="store_true",
                    help="load the files already in --work-dir, with the counts of its conversion-report.json")
    ap.add_argument("--port", type=int, default=DEFAULT_HTTPS_PORT, help=f"ClickHouse HTTPS port (default {DEFAULT_HTTPS_PORT})")
    ap.add_argument("--no-secure", action="store_true", help="plain HTTP; for tests against a local server only")
    ap.add_argument("--include", nargs="*", default=[], metavar="NAME", help="passed to the converter (e.g. consent_saves)")
    ap.add_argument("--exclude", nargs="*", default=[], metavar="NAME", help="passed to the converter")
    ap.add_argument("--all-config", action="store_true", help="passed to the converter")
    ap.add_argument("--jobs", type=int, default=DEFAULT_CONVERTER_JOBS,
                    help=f"files the converter converts in parallel (default {DEFAULT_CONVERTER_JOBS})")
    ap.add_argument("--limit-rows", type=int, default=None, metavar="N",
                    help="convert at most N rows per file (a trial; the counts checked are the trial's)")
    ap.add_argument("--from", dest="from_ts", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
                    help="event-time window start (UTC, inclusive); see 'Overlap with data already in ClickHouse'")
    ap.add_argument("--until", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
                    help="event-time window end (UTC, inclusive, millisecond precision), like the exporter's --until")
    ap.add_argument("--overlap", choices=(OVERLAP_SKIP, OVERLAP_REPLACE), default=None,
                    help="skip: import only Snowflake rows older than the earliest event ClickHouse already holds "
                         "(deletes nothing). replace: delete the window's rows in ClickHouse and load the "
                         "extract's (needs --from and --until and the CH_DELETE_* user)")
    ap.add_argument("--delete", action="store_true",
                    help="with --overlap replace: the go-ahead for the whole run, the delete and the load "
                         "(--yes is not needed); without it a replace only prints counts and the command to run")
    ap.add_argument("--allow-empty-replacement", action="store_true",
                    help="with --overlap replace: delete a table's window even though the extract has no row "
                         "in it to replace them")
    return ap


def main(argv=None, env=None) -> None:
    args = _build_parser().parse_args(argv)
    args.invocation = list(sys.argv[1:] if argv is None else argv)     # for the command a replace dry run prints
    if args.limit_rows is not None and args.limit_rows < 1:
        sys.exit("ERROR: --limit-rows must be >= 1")
    try:
        run(args, os.environ if env is None else env)
    except DriverError as error:
        sys.exit(f"ERROR: {error}")


if __name__ == "__main__":
    main()
