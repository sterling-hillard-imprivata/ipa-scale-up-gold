#!/usr/bin/env python3
"""
Batch loader for ClickHouse.

Reads INSERT SQL files from sql-output/ and sends them to ClickHouse in
configurable chunks via the HTTP interface (no clickhouse-client binary needed).

Usage:
    python3 load_clickhouse.py --host <host> --password <password>
    python3 load_clickhouse.py --host <host> --password <pw> --batch-inserts 5
    python3 load_clickhouse.py --host <host> --password <pw> --tables hl7_outbound_events
    python3 load_clickhouse.py --host <host> --password <pw> --dry-run

ClickHouse Cloud example (HTTP interface, port 8443):
    python3 load_clickhouse.py \\
        --host abc123.us-east-1.aws.clickhouse.cloud \\
        --port 8443 \\
        --user sterling_loader \\
        --password <password> \\
        --database patient_secure
"""

import argparse
import base64
import csv
import gzip
import io
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import NamedTuple

# Tables that live outside the --database (kept in step with TABLE_DATABASES in table_generators.py;
# SQL files already carry the database in their INSERT statements).
_TABLE_DATABASES = {"idv_proofing_events_silver_mv": "icp_idv"}

# The generator's default INSERT size, used only to estimate rows in the "Batch size" message.
_ASSUMED_ROWS_PER_INSERT = 5000


class Connection:
    """Where to send requests and how to authenticate. Nothing connects until post() is called."""

    def __init__(self, host, port, user, password, secure):
        self.host = host
        self.port = port
        self.secure = secure
        self._credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
        self._ssl_context = _make_ssl_context() if secure else None

    def url(self, query_string: str) -> str:
        scheme = "https" if self.secure else "http"
        return f"{scheme}://{self.host}:{self.port}/?{query_string}"

    def post(self, query_string: str, data: bytes, extra_headers: dict | None = None) -> None:
        req = urllib.request.Request(self.url(query_string), data=data, method="POST")
        req.add_header("Authorization", f"Basic {self._credentials}")
        req.add_header("Content-Type", "text/plain; charset=utf-8")
        req.add_header("Content-Length", str(len(data)))
        for name, value in (extra_headers or {}).items():
            req.add_header(name, value)
        try:
            with urllib.request.urlopen(req, context=self._ssl_context) as resp:
                resp.read()
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {e.code}: {body[:500]}")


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
              dry_run: bool) -> tuple[int, float]:
    """Load one SQL file, several INSERTs per request. Returns (total_inserts, elapsed_seconds)."""
    started_at = time.monotonic()
    batch = []
    total_inserts = 0
    rows_per_insert = None

    def send(inserts):
        if not dry_run:
            conn.post(f"database={database}", "\n".join(inserts).encode("utf-8"))

    for insert in _iter_inserts(filepath):
        if rows_per_insert is None:
            rows_per_insert = insert.count("\n    (")
        batch.append(insert)
        if len(batch) >= batch_inserts:
            send(batch)
            total_inserts += len(batch)
            rows_so_far = total_inserts * (rows_per_insert or 1)
            elapsed = time.monotonic() - started_at
            rows_per_sec = rows_so_far / elapsed if elapsed > 0 else 0
            print(f"    {total_inserts:>6} inserts  (~{rows_so_far:>10,} rows)  "
                  f"{rows_per_sec:>8,.0f} rows/s", flush=True)
            batch = []

    if batch:
        send(batch)
        total_inserts += len(batch)

    return total_inserts, time.monotonic() - started_at


# --- csv.gz files ------------------------------------------------------------------------

def _send_csv_chunk(conn: Connection, query: str, header: list, rows: list) -> None:
    """Gzip a batch of CSV rows in memory and POST it to ClickHouse."""
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        tw = io.TextIOWrapper(gz, encoding="utf-8", newline="")
        csv.writer(tw).writerows([header] + rows)
        tw.detach()
    conn.post(urllib.parse.urlencode({"query": query}), buf.getvalue(),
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

        def send():
            if not dry_run:
                _send_csv_chunk(conn, query, header, batch)

        for row in reader:
            batch.append(row)
            if len(batch) >= csv_chunk_rows:
                send()
                total_rows += len(batch)
                elapsed = time.monotonic() - started_at
                rows_per_sec = total_rows / elapsed if elapsed > 0 else 0
                print(f"    {total_rows:>10,} rows  {rows_per_sec:>8,.0f} rows/s", flush=True)
                batch = []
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
    parser.add_argument("--batch-inserts",   type=int, default=10,
                        help="INSERT statements per request for SQL files (default: 10)")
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
        inserts, elapsed = load_file(filepath, args.batch_inserts, conn, args.database, args.dry_run)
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

    targets = _find_targets(args.input_dir, args.tables)
    if not targets:
        print(f"ERROR: no .sql or .csv.gz files found in {args.input_dir!r}", file=sys.stderr)
        raise SystemExit(1)

    if args.tables:
        missing = [t for t in args.tables if t not in targets]
        if missing:
            print(f"ERROR: tables not found in {args.input_dir}: {missing}", file=sys.stderr)
            raise SystemExit(1)

    if args.dry_run:
        print("DRY RUN — no data will be sent to ClickHouse\n")

    print(f"Loading {len(targets)} table(s) → {args.host}:{args.port}/{args.database}")
    print(f"Batch size: {args.batch_inserts} INSERTs per request "
          f"(~{args.batch_inserts * _ASSUMED_ROWS_PER_INSERT:,} rows)\n")

    conn = Connection(args.host, args.port, args.user, args.password, args.secure)
    started_at = time.monotonic()
    summary = []
    for table_name in sorted(targets):
        target = targets[table_name]
        load_table = _load_sql_table if target.kind == "sql" else _load_csv_table
        summary.append(load_table(table_name, target, args, conn))

    _print_summary(summary, time.monotonic() - started_at)


if __name__ == "__main__":
    main()
