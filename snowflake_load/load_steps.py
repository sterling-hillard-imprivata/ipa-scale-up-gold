"""Loading one table through common/load_clickhouse.py and checking its row count and fingerprint after."""

import os
import subprocess
import sys
import time
from typing import Optional

# ch_access first: it puts ../common on sys.path, where load_clickhouse lives.
from ch_access import (
    COMMON, DATABASE, DriverError, count_rows, environment_without_secrets, error_summary,
    table_fingerprint,
)
from conversion_report import LOCATIONS

import convert_snowflake_extract as converter
import fingerprint

def progress_label(position: int, total: int, table: str) -> str:
    """'[4/7] activity_events': the prefix of every progress line of a table."""
    return f"[{position}/{total}] {table}"


# ---------------------------------------------------------------------------
# Loading one table
# ---------------------------------------------------------------------------

def run_loader(settings: dict, work_dir: str, table: str, dry_run: bool) -> subprocess.CompletedProcess:
    """Run common/load_clickhouse.py for one table of `work_dir`, capturing its output."""
    command = [sys.executable, os.path.join(COMMON, "load_clickhouse.py"), "--host", settings["host"],
               "--port", str(settings["port"]), "--user", settings["user"], "--database", DATABASE,
               "--input-dir", work_dir, "--tables", table]
    if not settings["secure"]:
        command.append("--no-secure")
    if dry_run:
        command.append("--dry-run")
    # The password reaches the loader through the environment it already reads, never through arguments.
    child_env = environment_without_secrets()
    child_env["CH_PASSWORD"] = settings["password"]
    return subprocess.run(command, capture_output=True, text=True, env=child_env)


def insert_table(settings: dict, work_dir: str, table: str, label: str, rows: int,
                  recovery: Optional[str]) -> None:
    """Run the loader for `table` and print its progress. Raises DriverError if it fails; the table may then
    hold some of its rows."""
    print(f"{label}: loading {rows:,} rows")
    result = run_loader(settings, work_dir, table, dry_run=False)
    # The loader prints file names, event types and row counts. Its error lines can carry ClickHouse's text.
    progress = [line for line in result.stdout.splitlines() if "ERROR" not in line]
    print("\n".join(progress))
    if result.returncode != 0:
        raise DriverError(
            f"loading {table} failed partway: {error_summary(result.stdout + result.stderr)}\n"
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


def check_row_count(conn, table: str, label: str, expected: int, rows_before: int, recovery: Optional[str],
                     upto_ms: Optional[int] = None) -> None:
    after = count_rows(conn, table, upto_ms)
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
        rows_before = count_rows(conn, table, upto_ms)
        print(f"{label}: the checks count events up to {converter.format_ms(upto_ms)}, the newest among the "
              "converted rows; newer rows (a live sink) are left out")
    fingerprint_before = table_fingerprint(conn, table, upto_ms)
    insert_table(settings, work_dir, table, label, expected, recovery)
    check_row_count(conn, table, label, expected, rows_before, recovery, upto_ms)
    _check_fingerprint(conn, table, label, expected_fp, fingerprint_before, rows_before, recovery, upto_ms)
    return time.monotonic() - started


def dry_run_checks(settings: dict, conn, work_dir: str, tables: list, expected_fp: dict) -> None:
    """Without sending anything: run the fingerprint query on every table (a missing SELECT shows up here, not
    after the load) and let the loader parse the converted files."""
    for table in tables:
        table_fingerprint(conn, table)
        print(f"{table}: fingerprint query ran; expecting {expected_fp[table].values['count']:,} rows")
        result = run_loader(settings, work_dir, table, dry_run=True)
        if result.returncode != 0:
            raise DriverError(f"the loader could not read the converted files of {table}: "
                              f"{error_summary(result.stdout + result.stderr)}")


def require_yes(args) -> None:
    if not args.yes:
        raise DriverError("this sends real patient data to the server above. Read the plan, then rerun "
                          "with --yes (and --reuse-converted to skip converting again).")
