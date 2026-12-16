#!/usr/bin/env python3
"""
IPA ClickHouse Gold Layer Data Generator

Generates synthetic INSERT SQL for load testing the 7 IPA Bronze tables, plus the
patient_secure.locations reference table that the gold views join. Bypasses Kafka
entirely — output SQL can be loaded directly into ClickHouse.

Migration numbers in comments (00044, 00050, ...) are the ClickHouse migrations that define the
patient_secure views this data feeds:

    00035  locations                       reference table, joined by activity_extract
    00040  configuration_settings_silver   retention period from the custom-settings snapshot
    00044  activity_extract                seven UNION ALL "arms":
                                             arm 1  Enrollment: Success / SuccessWithDuplicateFound
                                             arm 2  Enrollment: DuplicateFound
                                             arm 3  Identification
                                             arm 4  Identification: MultipleMatchesSuccess / Failed
                                             arm 5  Verification
                                             arm 6  EmergencySearch
                                             arm 7  Enrollment: ReEnrollment
    00045  inactive_patients               patients with no activity inside the retention period
    00046  audit_extract                   patient audit events, deletions resolved to their creation
    00047  patient_update_history
    00048  imported_data
    00049  hl7_outbound_summary            failed / successful / unsent photo uploads
    00050  face_biometric_enrollment_licenses
    00051  idv_entitlement_inquiries       finished ID-proofing inquiries (reads icp_idv)
    00052  activity_summary
    00053  entitlements_usage              counts those inquiries by template type

Rows are correlated across tables (see "Correlated entities"): the gold views
(activity_extract, inactive_patients, audit_extract, face_biometric_enrollment_licenses,
...) join events by tenant, workflow, patient and authenticator, so independently random
rows would leave them near-empty. Check the result with local_check.py.

All tables live in the patient_secure schema. Each table has 9 shared
metadata_* columns plus event-type-specific column groups. Each INSERT
covers rows of a single event type so only the relevant column group is
named; other columns get their schema DEFAULT values.

Usage:
    python generate_data.py                           # 1M rows/table, ./sql-output/
    python generate_data.py --rows 100000             # quick test
    python generate_data.py --rows 5000000 --batch-size 10000
    python generate_data.py --tables patient_audit_events activity_events
    python generate_data.py --rows-map hl7_outbound_events=8000000 patient_audit_events=3000000
    python generate_data.py --profile snowflake_profile.json    # shaped after the real data

Profile mode (--profile) draws tenants, timestamps, event mixes, categories and null rates from
an aggregate profile of the real data instead of the built-in distributions; see index.md and
profile_snowflake.py. Without --profile the output is the built-in distributions, unchanged.
"""

import argparse
import csv
import datetime
import gzip
import os
import random
import sys
import time

from generator_common import set_entity_pool, set_tenant_prefix
from ipa_profile import ProfileError
from table_generators import (
    FIXED_ROWS, OPT_IN_TABLES, TABLES, TABLE_DATABASES, _reset_location_seq, apply_profile,
)


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def _validate_generators():
    """Check that every generator returns as many values as it has columns."""
    for name, gen_fn in TABLES.items():
        _event_type, cols, row = gen_fn()
        fields = _split_sql_values(row[1:-1])
        if len(fields) != len(cols):
            raise AssertionError(
                f"{name}: generator produces {len(fields)} fields "
                f"but cols tuple has {len(cols)}"
            )


# ---------------------------------------------------------------------------
# SQL splitting (handles nested brackets for arrays/maps/tuples)
# ---------------------------------------------------------------------------

def _split_sql_values(s: str) -> list:
    """Split a comma-separated list of SQL literals, ignoring commas inside quotes and
    inside (), [] or {}. A quote inside a string is written as two quotes ('')."""
    parts = []
    current = []
    in_quote = False
    depth = 0
    i = 0
    while i < len(s):
        c = s[i]
        if c == "'" and not in_quote:
            in_quote = True
            current.append(c)
        elif c == "'" and in_quote:
            if i + 1 < len(s) and s[i + 1] == "'":
                current.append("''")      # escaped quote: still inside the string
                i += 2
                continue
            in_quote = False
            current.append(c)
        elif not in_quote and c in "([{":
            depth += 1
            current.append(c)
        elif not in_quote and c in ")]}":
            depth -= 1
            current.append(c)
        elif c == "," and not in_quote and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(c)
        i += 1
    if current:
        parts.append("".join(current))
    return parts


# ---------------------------------------------------------------------------
# Output writers
# ---------------------------------------------------------------------------

def _report_progress(written: int, total: int, started_at: float) -> None:
    elapsed = time.monotonic() - started_at
    rows_per_sec = written / elapsed if elapsed > 0 else 0
    percent = written / total * 100
    print(f"  {percent:5.1f}%  {written:>9,} / {total:,}  ({rows_per_sec:,.0f} rows/s)", flush=True)


def _insert_statement(table_name: str, cols: tuple, rows: list) -> str:
    database = TABLE_DATABASES.get(table_name, "patient_secure")
    values = ",\n    ".join(rows)
    return f"INSERT INTO {database}.{table_name} ({', '.join(cols)}) VALUES\n    {values};\n\n"


# ClickHouse rejects an INSERT that touches more than 100 partitions (max_partitions_per_insert_block).
# `locations` is partitioned by tenant, so one INSERT may carry rows of at most this many tenants.
MAX_PARTITIONS_PER_INSERT = 100
_PARTITIONED_BY_FIRST_COLUMN = {"locations"}


def _within_partition_limit(table_name, rows):
    """Split `rows` (SQL tuples) into runs that touch at most MAX_PARTITIONS_PER_INSERT tenants,
    for tables partitioned by their first column, a tenant id. Other tables come back whole."""
    if table_name not in _PARTITIONED_BY_FIRST_COLUMN:
        return [rows]
    chunks, current, seen = [], [], set()
    for row in rows:
        tenant = row.split("'", 2)[1]
        if tenant not in seen and len(seen) == MAX_PARTITIONS_PER_INSERT:
            chunks.append(current)
            current, seen = [], set()
        seen.add(tenant)
        current.append(row)
    chunks.append(current)
    return chunks


def write_sql(table_name: str, gen_fn, rows: int, batch_size: int, out_dir: str):
    """Write <out_dir>/<table_name>.sql. Each batch becomes one INSERT per column group, since
    an INSERT can only name one set of columns. Returns (path, elapsed_seconds)."""
    path = os.path.join(out_dir, f"{table_name}.sql")
    written = 0
    started_at = time.monotonic()
    report_every = max(batch_size, rows // 20)
    try:
        with open(path, "w") as f:
            while written < rows:
                batch = min(batch_size, rows - written)
                rows_by_cols = {}
                for _ in range(batch):
                    _event_type, cols, row = gen_fn()
                    rows_by_cols.setdefault(cols, []).append(row)
                for cols, row_list in rows_by_cols.items():
                    for chunk in _within_partition_limit(table_name, row_list):
                        f.write(_insert_statement(table_name, cols, chunk))
                written += batch
                if written % report_every == 0 or written == rows:
                    _report_progress(written, rows, started_at)
    except OSError as e:
        try:
            os.remove(path)
        except OSError:
            pass
        raise RuntimeError(f"write_sql failed for {table_name}: {e}") from e
    return path, time.monotonic() - started_at


def _sql_val_to_csv(sql_val: str) -> str:
    """Convert a single SQL-formatted value to its CSV cell representation."""
    s = sql_val.strip()
    if s == "NULL":
        return r"\N"
    if s.startswith("'") and s.endswith("'") and len(s) >= 2:
        return s[1:-1].replace("''", "'")
    return s


class _CsvTarget:
    """One gzipped CSV file, for one event type."""

    def __init__(self, path, cols):
        self.path = path
        self.row_count = 0
        self._gz = gzip.open(path, "wt", newline="", encoding="utf-8")
        self._writer = csv.writer(self._gz, quoting=csv.QUOTE_MINIMAL)
        self._writer.writerow(cols)

    def write(self, values_str):
        sql_values = _split_sql_values(values_str[1:-1])
        self._writer.writerow([_sql_val_to_csv(v) for v in sql_values])
        self.row_count += 1

    def close(self):
        try:
            self._gz.close()
        except OSError:
            pass


def write_gzipped_csv(table_name: str, gen_fn, rows: int, out_dir: str):
    """Write one gzipped CSV per event type. Returns list of (path, row_count, elapsed_sec)."""
    started_at = time.monotonic()
    written = 0
    report_every = max(1000, rows // 20)
    targets = {}   # event type -> _CsvTarget
    try:
        while written < rows:
            event_type, cols, values_str = gen_fn()
            if event_type not in targets:
                path = os.path.join(out_dir, f"{table_name}__{event_type}.csv.gz")
                targets[event_type] = _CsvTarget(path, cols)
            targets[event_type].write(values_str)
            written += 1
            if written % report_every == 0 or written == rows:
                _report_progress(written, rows, started_at)
    except OSError as e:
        raise RuntimeError(f"write_gzipped_csv failed for {table_name}: {e}") from e
    finally:
        for target in targets.values():
            target.close()

    elapsed = time.monotonic() - started_at
    return [(t.path, t.row_count, elapsed) for t in targets.values()]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _build_parser():
    parser = argparse.ArgumentParser(description="Generate IPA ClickHouse load-test data")
    parser.add_argument("--rows",       type=int, default=1_000_000,
                        help="Rows per table (default: 1 000 000)")
    parser.add_argument("--batch-size", type=int, default=5_000,
                        help="INSERT batch size (default: 5 000)")
    parser.add_argument("--output-dir", type=str, default="./sql-output",
                        help="Output directory (default: ./sql-output)")
    parser.add_argument("--tables",     nargs="*", default=None,
                        help="Specific tables to generate (default: the 8 patient_secure tables, "
                             "locations included; idv_proofing_events_silver_mv, written to "
                             "icp_idv, only when named)")
    parser.add_argument("--tenant-prefix", default="tenant_",
                        help="Tenant id prefix: tenants are <prefix>0001..<prefix>0050, or up to the "
                             "profile's tenant count with --profile (default: tenant_). "
                             "Use a distinct one to load beside earlier generated data.")
    parser.add_argument("--profile", default=None, metavar="PATH",
                        help="Shape the data after this profile of the real data (written by "
                             "profile_snowflake.py). Unreadable or incomplete profiles are an error.")
    parser.add_argument("--end-date", default=None, metavar="YYYY-MM-DD",
                        help="With --profile: end of the generated timeline (default: the "
                             "profile's last day)")
    parser.add_argument("--entity-pool", type=int, default=None,
                        help="Size of the shared entity space (tenant/patient/workflow/authenticator "
                             "keys reused across events). Default: rows/10, 100..200000. Smaller "
                             "means more cross-event matches per row.")
    parser.add_argument("--rows-map",   nargs="*", default=None, metavar="TABLE=N",
                        help="Per-table row overrides: TABLE=N ...")
    parser.add_argument("--format",     choices=["sql", "gzip-csv"], default="sql",
                        help="Output format: sql (default) or gzip-csv")
    parser.add_argument("--seed",       type=int, default=None,
                        help="RNG seed for row generation (pool generation always uses seed 42)")
    return parser


def _parse_rows_map(parser, entries):
    """Row counts per table: the fixed-size tables, then any TABLE=N overrides."""
    rows_map = dict(FIXED_ROWS)
    for entry in entries or []:
        if "=" not in entry:
            parser.error(f"--rows-map entries must be TABLE=N, got: {entry!r}")
        table, n = entry.split("=", 1)
        if table not in TABLES:
            parser.error(f"--rows-map unknown table {table!r}")
        try:
            rows_map[table] = int(n)
        except ValueError:
            parser.error(f"--rows-map row count must be integer, got: {n!r}")
        if rows_map[table] < 1:
            parser.error(f"--rows-map row count must be >= 1 for {table}")
    if rows_map.get("locations", 0) > FIXED_ROWS["locations"]:
        parser.error(f"--rows-map locations must be <= {FIXED_ROWS['locations']} "
                     "(one row per tenant and location id)")
    return rows_map


def _write_table(table_name, table_rows, args, summary):
    """Generate one table in the chosen format and add its (name, size_mb, seconds) to summary."""
    gen_fn = TABLES[table_name]
    if args.format == "sql":
        path, elapsed = write_sql(table_name, gen_fn, table_rows, args.batch_size, args.output_dir)
        size_mb = os.path.getsize(path) / 1_048_576
        summary.append((table_name, size_mb, elapsed))
        print(f"  → {path}  ({size_mb:.0f} MB, {elapsed:.1f}s)\n")
        return

    results = write_gzipped_csv(table_name, gen_fn, table_rows, args.output_dir)
    table_elapsed = results[-1][2] if results else 0
    for path, count, _ in results:
        size_mb = os.path.getsize(path) / 1_048_576
        event_type = os.path.basename(path)[len(table_name) + 2:].removesuffix(".csv.gz")
        print(f"  → {path}  ({count:,} rows, {size_mb:.1f} MB)")
        summary.append((f"{table_name}/{event_type}", size_mb, table_elapsed))
    print()


def _print_summary(summary, total_elapsed, output_dir):
    total_mb = sum(size_mb for _, size_mb, _ in summary)
    print("─" * 62)
    print(f"  {'table/event_type':<42}  {'size':>7}  {'time':>6}")
    print("─" * 62)
    for name, mb, sec in summary:
        print(f"  {name:<42}  {mb:>6.1f}M  {sec:>5.1f}s")
    print("─" * 62)
    print(f"  {'TOTAL':<42}  {total_mb:>6.1f}M  {total_elapsed:>5.1f}s")
    print()
    print("Load into ClickHouse:")
    print(f"  python3 ../common/load_clickhouse.py --host <host> --password <pw> --input-dir {output_dir}")


def main():
    parser = _build_parser()
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)
    try:
        set_tenant_prefix(args.tenant_prefix)
    except ValueError as e:
        parser.error(str(e))
    if args.end_date and not args.profile:
        parser.error("--end-date only applies with --profile")
    if args.profile:
        try:
            end_date = datetime.date.fromisoformat(args.end_date) if args.end_date else None
        except ValueError:
            parser.error(f"--end-date must be YYYY-MM-DD, got {args.end_date!r}")
        try:
            profile = apply_profile(args.profile, args.tenant_prefix, end_date)
        except ProfileError as e:
            parser.error(str(e))
        print(f"Profile {args.profile}: {profile.tenant_count:,} tenants, "
              f"{profile.location_total:,} locations, "
              f"{datetime.datetime.fromtimestamp(profile.window_start_ms / 1000, datetime.timezone.utc):%Y-%m-%d}"
              f" .. {datetime.datetime.fromtimestamp(profile.window_end_ms / 1000, datetime.timezone.utc):%Y-%m-%d}")

    if args.rows < 1:
        parser.error("--rows must be >= 1")
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")

    target_tables = args.tables if args.tables else [t for t in TABLES if t not in OPT_IN_TABLES]
    invalid = [t for t in target_tables if t not in TABLES]
    if invalid:
        parser.error(f"Unknown tables: {invalid}. Valid: {list(TABLES.keys())}")

    rows_map = _parse_rows_map(parser, args.rows_map)

    biggest = max([args.rows] + [n for t, n in rows_map.items() if t != "locations"])
    set_entity_pool(args.entity_pool if args.entity_pool else max(100, biggest // 10))

    try:
        _validate_generators()
    except AssertionError as e:
        print(f"ERROR: column count mismatch — {e}", file=sys.stderr)
        raise SystemExit(1)
    _reset_location_seq()   # validation drew a location row from the sequence

    try:
        os.makedirs(args.output_dir, exist_ok=True)
    except OSError as e:
        print(f"ERROR: cannot create output directory {args.output_dir!r}: {e}", file=sys.stderr)
        raise SystemExit(1)

    total_rows = sum(rows_map.get(t, args.rows) for t in target_tables)
    print(f"Generating {total_rows:,} rows across {len(target_tables)} tables "
          f"→ {args.output_dir}/ ({args.format})")
    print()

    started_at = time.monotonic()
    summary = []
    for table_name in target_tables:
        table_rows = rows_map.get(table_name, args.rows)
        print(f"→ {table_name}  ({table_rows:,} rows)")
        try:
            _write_table(table_name, table_rows, args, summary)
        except RuntimeError as e:
            print(f"  ERROR: {e}", flush=True)
            raise SystemExit(1)

    _print_summary(summary, time.monotonic() - started_at, args.output_dir)


if __name__ == "__main__":
    main()
