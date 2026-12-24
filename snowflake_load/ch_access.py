"""Talking to ClickHouse: the connection settings from the environment, error text that never shows a row
value, row counts, the schema check against bronze_schema.json and the fingerprint query."""

import json
import os
import re
import sys
from typing import Optional

HERE = os.path.dirname(os.path.abspath(__file__))
# The HTTPS loader is shared with the synthetic-data feature and lives in ../common. This module is imported before
# any module that imports it, so the path is set here, once.
COMMON = os.path.join(os.path.dirname(HERE), "common")
sys.path.insert(0, COMMON)

from convert_snowflake_extract import mask  # noqa: E402
import dump_bronze_schema  # noqa: E402
import fingerprint  # noqa: E402


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DATABASE = "patient_secure"
SCHEMA_FILE = os.path.join(HERE, "bronze_schema.json")
LOCATIONS = "locations"            # no event time: never part of a window, never deleted from
IDV_TABLE = "idv_proofing_events_silver_mv"   # lives in another database; converted on request, never loaded here

# How many offending columns the schema check lists per table, and how many unknown server columns it names.
SCHEMA_MISMATCHES_SHOWN = 10
SCHEMA_EXTRA_COLUMNS_SHOWN = 5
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
