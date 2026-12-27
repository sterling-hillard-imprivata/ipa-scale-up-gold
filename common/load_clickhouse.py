#!/usr/bin/env python3
"""
Batch loader for ClickHouse.

Reads INSERT SQL files from sql-output/ and sends them to ClickHouse in
configurable chunks via the HTTP interface (no clickhouse-client binary needed).

Usage:
    python3 load_clickhouse.py --host <host> --password <password>
    python3 load_clickhouse.py --host <host> --password <pw> --tables hl7_outbound_events --skip-inserts 120
    python3 load_clickhouse.py --host <host> --password <pw> --tables hl7_outbound_events
    python3 load_clickhouse.py --host <host> --password <pw> --dry-run

ClickHouse Cloud example (HTTP interface, port 8443):
    python3 load_clickhouse.py \\
        --host abc123.us-east-1.aws.clickhouse.cloud \\
        --port 8443 \\
        --user my_loader \\
        --password <password> \\
        --database patient_secure
"""

import argparse
import base64
import csv
import gzip
import http.client
import io
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import NamedTuple

# The csv module rejects any field over 131,072 characters. Converted Snowflake extracts and raw_events.raw hold
# JSON values longer than that (the converter raises the same limit), so the loader must read them back.
csv.field_size_limit(1 << 30)

# Tables that live outside the --database (kept in step with TABLE_DATABASES in table_generators.py;
# SQL files already carry the database in their INSERT statements).
_TABLE_DATABASES = {"idv_proofing_events_silver_mv": "icp_idv"}

# Tables that are PARTITION BY a column, and the limit on how many partitions one INSERT may touch
# (ClickHouse max_partitions_per_insert_block; keep it equal to generate_data.MAX_PARTITIONS_PER_INSERT).
# An insert over the limit is rejected with TOO_MANY_PARTS, so a CSV chunk is cut before it would
# reach a 101st partition. Rows of one partition are contiguous in the generated files, so this
# costs no extra requests beyond the cut.
_PARTITION_KEYS = {"locations": "tenant_id"}
_MAX_PARTITIONS_PER_INSERT = 100

# Seconds to wait for ClickHouse to answer one request before giving up. A dropped connection
# otherwise leaves the loader waiting forever.
DEFAULT_REQUEST_TIMEOUT = 120


class Connection:
    """Where to send requests and how to authenticate. Nothing connects until post() is called."""

    def __init__(self, host, port, user, password, secure, timeout=DEFAULT_REQUEST_TIMEOUT):
        self.timeout = timeout
        self.host = host
        self.port = port
        self.secure = secure
        self._credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
        self._ssl_context = _make_ssl_context() if secure else None

    def url(self, query_string: str) -> str:
        scheme = "https" if self.secure else "http"
        return f"{scheme}://{self.host}:{self.port}/?{query_string}"

    def request(self, query_string: str, data: bytes, extra_headers: dict | None = None) -> str:
        """POST `data` and return the response body. Raises RuntimeError on any failure."""
        req = urllib.request.Request(self.url(query_string), data=data, method="POST")
        req.add_header("Authorization", f"Basic {self._credentials}")
        req.add_header("Content-Type", "text/plain; charset=utf-8")
        req.add_header("Content-Length", str(len(data)))
        for name, value in (extra_headers or {}).items():
            req.add_header(name, value)
        try:
            with urllib.request.urlopen(req, context=self._ssl_context, timeout=self.timeout) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {e.code}: {body[:500]}")
        except TimeoutError:
            raise RuntimeError(f"no answer from {self.host} within {self.timeout}s (the request may or "
                               "may not have been applied)") from None
        except (urllib.error.URLError, ConnectionError, ssl.SSLError, http.client.HTTPException) as e:
            raise RuntimeError(f"connection to {self.host} failed: {getattr(e, 'reason', e)} (the "
                               "request may or may not have been applied)") from e

    def post(self, query_string: str, data: bytes, extra_headers: dict | None = None) -> None:
        self.request(query_string, data, extra_headers)

    def query(self, sql: str, database: str | None = None) -> str:
        """Run one read statement and return its body (TabSeparated unless the SQL says FORMAT)."""
        return self.request(urllib.parse.urlencode({"database": database} if database else {}), sql.encode("utf-8"))


def _make_ssl_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    # ClickHouse Cloud uses valid certs, but Python 3.12 TLS renegotiation
    # can cause UNEXPECTED_EOF on some network paths — allow legacy negotiation.
    ctx.options |= getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0)
    return ctx


class Target(NamedTuple):
    """The files to load for one table: SQL files or csv.gz files, never both."""
    kind: str      # "sql" or "csv"
    files: list


def _find_targets(input_dir: str, tables_filter: list | None) -> dict:
    """
    Returns {table_name: Target}.
    SQL files take precedence over csv.gz when both exist for the same table.
    """
    result = {}
    for fname in sorted(os.listdir(input_dir)):
        fpath = os.path.join(input_dir, fname)
        if fname.endswith(".sql"):
            table = os.path.splitext(fname)[0]
            result[table] = Target("sql", [fpath])
        elif fname.endswith(".csv.gz") and "__" in fname:
            table = fname.split("__")[0]
            if table not in result:
                result[table] = Target("csv", [])
            if result[table].kind == "csv":
                result[table].files.append(fpath)
    if tables_filter:
        result = {t: v for t, v in result.items() if t in tables_filter}
    return result


def _database_for(table_name: str, default: str) -> str:
    return _TABLE_DATABASES.get(table_name, default)


# --- SQL files ---------------------------------------------------------------------------

def _iter_inserts(filepath: str):
    """Yield one INSERT statement at a time from a SQL file."""
    buf = []
    with open(filepath) as f:
        for line in f:
            if line.startswith("INSERT INTO") and buf:
                yield "".join(buf)
                buf = []
            buf.append(line)
    if buf:
        yield "".join(buf)


def load_file(filepath: str, batch_inserts: int, conn: Connection, database: str,
              dry_run: bool, skip_inserts: int = 0) -> tuple[int, float]:
    """Load one SQL file, several INSERTs per request. The first `skip_inserts` INSERTs are read
    and not sent (to resume a load). Returns (inserts sent, elapsed_seconds). A failed request
    raises RuntimeError saying how many INSERTs of the file were sent before it."""
    started_at = time.monotonic()
    batch = []
    sent = 0
    sent_rows = 0

    def send(inserts):
        nonlocal sent, sent_rows
        if not dry_run:
            try:
                conn.post(f"database={database}", "\n".join(inserts).encode("utf-8"))
            except RuntimeError as e:
                done = skip_inserts + sent
                raise RuntimeError(
                    f"{e}\n  {done} INSERTs of this file were sent before the failing request, which "
                    f"held INSERTs {done + 1}-{done + len(inserts)}. To resume, rerun with --tables "
                    f"for this table and --skip-inserts {done}. If the failing request was applied, "
                    "its rows load twice unless the server drops the identical block.") from e
        sent += len(inserts)
        sent_rows += sum(i.count("\n    (") for i in inserts)

    for number, insert in enumerate(_iter_inserts(filepath), start=1):
        if number <= skip_inserts:
            continue
        batch.append(insert)
        if len(batch) >= batch_inserts:
            send(batch)
            elapsed = time.monotonic() - started_at
            print(f"    {skip_inserts + sent:>6} inserts  ({sent_rows:>10,} rows sent)  "
                  f"{sent_rows / elapsed if elapsed > 0 else 0:>8,.0f} rows/s", flush=True)
            batch = []

    if batch:
        send(batch)

    return sent, time.monotonic() - started_at


# --- csv.gz files ------------------------------------------------------------------------

# Sent with every CSV insert. ClickHouse trims the whitespace around an unquoted CSV field unless told not
# to, and the converter writes a field unquoted when it needs no quoting, so a value such as " lead" would
# be stored as "lead". With the trim off the value is kept exactly as written.
CSV_INSERT_SETTINGS = {"input_format_csv_trim_whitespaces": "0"}


def _send_csv_chunk(conn: Connection, query: str, header: list, rows: list) -> None:
    """Gzip a batch of CSV rows in memory and POST it to ClickHouse."""
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        tw = io.TextIOWrapper(gz, encoding="utf-8", newline="")
        csv.writer(tw).writerows([header] + rows)
        tw.detach()
    conn.post(urllib.parse.urlencode({"query": query, **CSV_INSERT_SETTINGS}), buf.getvalue(),
              extra_headers={"Content-Encoding": "gzip"})


def _load_csv_file(filepath: str, table_name: str, csv_chunk_rows: int, conn: Connection,
                   database: str, dry_run: bool) -> tuple[int, float]:
    """Load one .csv.gz file in row-batched chunks. Returns (total_rows, elapsed)."""
    started_at = time.monotonic()
    total_rows = 0
    batch: list = []

    with gzip.open(filepath, "rt", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        query = (f"INSERT INTO {_database_for(table_name, database)}.{table_name} "
                 f"({', '.join(header)}) FORMAT CSVWithNames")
        key_column = _PARTITION_KEYS.get(table_name)
        if key_column is not None and key_column not in header:
            raise RuntimeError(f"{filepath} has no {key_column} column, which {table_name} is partitioned by")
        key_index = header.index(key_column) if key_column is not None else None
        batch_partitions: set = set()

        def send():
            if not dry_run:
                _send_csv_chunk(conn, query, header, batch)

        for row in reader:
            if key_index is not None and row[key_index] not in batch_partitions \
                    and len(batch_partitions) >= _MAX_PARTITIONS_PER_INSERT:
                send()
                total_rows += len(batch)
                batch, batch_partitions = [], set()
            batch.append(row)
            if key_index is not None:
                batch_partitions.add(row[key_index])
            if len(batch) >= csv_chunk_rows:
                send()
                total_rows += len(batch)
                elapsed = time.monotonic() - started_at
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
                print(f"    {total_rows:>10,} rows  {rows_per_sec:>8,.0f} rows/s", flush=True)
                batch, batch_partitions = [], set()
        if batch:
            send()
            total_rows += len(batch)

    return total_rows, time.monotonic() - started_at


# --- command line ------------------------------------------------------------------------

def _default_password() -> str:
    """Password from CH_PASSWORD_FILE (first line) or CH_PASSWORD, so it never has to be typed
    on the command line or pasted into a chat."""
    path = os.environ.get("CH_PASSWORD_FILE")
    if path:
        with open(path, encoding="utf-8") as f:
            return f.readline().rstrip("\r\n")
    return os.environ.get("CH_PASSWORD", "")


def _build_parser():
    parser = argparse.ArgumentParser(
        description="Batch-load IPA SQL files into ClickHouse")
    parser.add_argument("--host",          required=True,
                        help="ClickHouse host")
    parser.add_argument("--port",          type=int, default=8443,
                        help="ClickHouse HTTP port (default: 8443 for HTTPS)")
    parser.add_argument("--user",          default="default",
                        help="ClickHouse user (default: default)")
    parser.add_argument("--password",      default=_default_password(),
                        help="ClickHouse password. Prefer CH_PASSWORD_FILE (path to a file holding "
                             "it) or CH_PASSWORD: a value given here shows in the process list "
                             "and shell history")
    parser.add_argument("--database",      default="default",
                        help="ClickHouse database (default: default)")
    parser.add_argument("--secure",        action="store_true", default=True,
                        help="Use TLS (default: on; use --no-secure to disable)")
    parser.add_argument("--no-secure",     dest="secure", action="store_false")
    parser.add_argument("--input-dir",     default="./sql-output",
                        help="Directory containing .sql files (default: ./sql-output)")
    parser.add_argument("--batch-inserts",   type=int, default=1,
                        help="INSERT statements per request for SQL files (default: 1; ClickHouse "
                             "Cloud dropped the connection on requests holding several large INSERTs)")
    parser.add_argument("--request-timeout", type=int, default=DEFAULT_REQUEST_TIMEOUT,
                        help=f"Seconds to wait for each answer (default: {DEFAULT_REQUEST_TIMEOUT})")
    parser.add_argument("--skip-inserts",  type=int, default=0,
                        help="Resume a SQL load: skip this many INSERTs at the start of the file. "
                             "Needs --tables with exactly one SQL table; a failed load prints the number")
    parser.add_argument("--csv-chunk-rows", type=int, default=50_000,
                        help="Rows per gzip chunk for CSV files (default: 50 000)")
    parser.add_argument("--tables",        nargs="*", default=None,
                        help="Specific tables to load (default: all in input-dir)")
    parser.add_argument("--dry-run",       action="store_true",
                        help="Parse files and report what would be sent, without connecting")
    return parser


def _load_sql_table(table_name, target, args, conn):
    """Returns (table, inserts, seconds) for the summary."""
    filepath = target.files[0]
    size_mb = os.path.getsize(filepath) / 1_048_576
    print(f"→ {table_name}  ({size_mb:.0f} MB)")
    try:
        inserts, elapsed = load_file(filepath, args.batch_inserts, conn, args.database, args.dry_run,
                                     args.skip_inserts)
    except RuntimeError as e:
        print(f"\n  ERROR loading {table_name}: {e}", file=sys.stderr)
        raise SystemExit(1)
    print(f"  ✓ {inserts:,} inserts in {elapsed:.1f}s\n")
    return table_name, inserts, elapsed


def _load_csv_table(table_name, target, args, conn):
    """Returns (table, rows, seconds) for the summary."""
    files = target.files
    total_size_mb = sum(os.path.getsize(fp) / 1_048_576 for fp in files)
    print(f"→ {table_name}  ({len(files)} csv.gz files, {total_size_mb:.1f} MB total)")
    total_rows = 0
    total_elapsed = 0.0
    for filepath in files:
        event_type = os.path.basename(filepath)[len(table_name) + 2:].removesuffix(".csv.gz")
        size_mb = os.path.getsize(filepath) / 1_048_576
        print(f"  {event_type}  ({size_mb:.1f} MB)")
        try:
            rows, elapsed = _load_csv_file(filepath, table_name, args.csv_chunk_rows, conn,
                                           args.database, args.dry_run)
        except RuntimeError as e:
            print(f"\n  ERROR loading {filepath}: {e}", file=sys.stderr)
            raise SystemExit(1)
        total_rows += rows
        total_elapsed += elapsed
        print(f"    ✓ {rows:,} rows in {elapsed:.1f}s")
    print(f"  ✓ {total_rows:,} total rows in {total_elapsed:.1f}s\n")
    return table_name, total_rows, total_elapsed


def _print_summary(summary, total_elapsed):
    print("─" * 62)
    print(f"  {'table':<36}  {'rows/inserts':>12}  {'time':>6}")
    print("─" * 62)
    for name, count, seconds in summary:
        print(f"  {name:<36}  {count:>12,}  {seconds:>5.1f}s")
    print("─" * 62)
    print(f"  {'TOTAL':<36}  {sum(count for _, count, _ in summary):>12,}  {total_elapsed:>5.1f}s")


def main():
    parser = _build_parser()
    args = parser.parse_args()

    if args.batch_inserts < 1:
        parser.error("--batch-inserts must be >= 1")
    if args.csv_chunk_rows < 1:
        parser.error("--csv-chunk-rows must be >= 1")
    if args.request_timeout < 1:
        parser.error("--request-timeout must be >= 1")
    if args.skip_inserts < 0:
        parser.error("--skip-inserts must be >= 0")
    if args.skip_inserts and not (args.tables and len(args.tables) == 1):
        parser.error("--skip-inserts needs --tables with exactly one table")

    targets = _find_targets(args.input_dir, args.tables)
    if not targets:
        print(f"ERROR: no .sql or .csv.gz files found in {args.input_dir!r}", file=sys.stderr)
        raise SystemExit(1)

    if args.tables:
        missing = [t for t in args.tables if t not in targets]
        if missing:
            print(f"ERROR: tables not found in {args.input_dir}: {missing}", file=sys.stderr)
            raise SystemExit(1)

    if args.skip_inserts and targets[args.tables[0]].kind != "sql":
        print(f"ERROR: --skip-inserts only applies to SQL files, and {args.tables[0]} is loaded from csv.gz",
              file=sys.stderr)
        raise SystemExit(1)

    if args.dry_run:
        print("DRY RUN — no data will be sent to ClickHouse\n")

    print(f"Loading {len(targets)} table(s) → {args.host}:{args.port}/{args.database}")
    print(f"Batch size: {args.batch_inserts} INSERTs per request; request timeout {args.request_timeout}s\n")

    conn = Connection(args.host, args.port, args.user, args.password, args.secure, args.request_timeout)
    started_at = time.monotonic()
    summary = []
    for table_name in sorted(targets):
        target = targets[table_name]
        load_table = _load_sql_table if target.kind == "sql" else _load_csv_table
        summary.append(load_table(table_name, target, args, conn))

    _print_summary(summary, time.monotonic() - started_at)


if __name__ == "__main__":
    main()
