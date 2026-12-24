"""Loading one table through common/load_clickhouse.py and checking its row count and fingerprint after."""

import os
import subprocess
import sys
import time
from dataclasses import dataclass, replace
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


@dataclass
class TableLoad:
    """One table's load: where its converted files are, what the conversion expects of it, and the state of the
    table just before. load_table and its two checks take this instead of a long list of values."""
    settings: dict                  # the loader user's connection settings
    conn: object                    # the loader user's open connection
    work_dir: str                   # where the converted files are
    table: str
    label: str                      # the prefix of every progress line, e.g. "[4/7] activity_events"
    expected: int                   # rows the conversion wrote
    expected_fp: object             # the fingerprint of those rows
    rows_before: int                # the table's row count just before this load (after a delete, in replace mode)
    recovery: Optional[str] = None  # replaces the clean-up advice of the failure messages (the overlap modes have their own)
    upto_ms: Optional[int] = None   # --checks-up-to-extract-end: count only events at or before this event time


def check_row_count(job: TableLoad) -> None:
    """Raises DriverError unless the table gained exactly the rows the conversion wrote."""
    after = count_rows(job.conn, job.table, job.upto_ms)
    loaded = after - job.rows_before
    if loaded != job.expected:
        bound = ""
        if job.upto_ms is not None:
            bound = f" (counted up to event time {converter.format_ms(job.upto_ms)})"
        raise DriverError(
            f"{job.table}: the conversion wrote {job.expected:,} rows but {DATABASE}.{job.table} gained "
            f"{loaded:,} (was {job.rows_before:,}, now {after:,}){bound}. Stopped; nothing after this table was "
            f"loaded. " + (job.recovery or _count_mismatch_advice(job.table, job.rows_before)))
    print(f"{job.label}: count checked: {DATABASE}.{job.table} gained {loaded:,} rows, as converted")


def _check_fingerprint(job: TableLoad, fingerprint_before) -> None:
    """Raises DriverError unless the loaded rows have the fingerprint of the converted rows."""
    table = job.table
    wrong = fingerprint.differences(job.expected_fp, fingerprint_before,
                                    table_fingerprint(job.conn, table, job.upto_ms))
    if wrong:
        names = ", ".join(fingerprint.LABELS[key] for key in wrong)
        if job.rows_before and not job.recovery:
            cleanup = (f"{DATABASE}.{table} held rows before this load, so TRUNCATE would remove them too; an "
                       "admin must decide which rows to delete")
        else:
            cleanup = f"An admin should TRUNCATE TABLE {DATABASE}.{table}"
        advice = (f"{job.recovery} Find the cause first (see 'When the fingerprint differs' in the README)."
                  if job.recovery
                  else f"{cleanup}, then find the cause before loading again (see 'When the fingerprint differs' "
                       "in the README).")
        raise DriverError(
            f"{table}: the row count matched but the fingerprint of the loaded rows differs from the source "
            f"files in: {names}. The loaded table does not hold what the extract held. Stopped; nothing after "
            f"this table was loaded. {advice}")
    parts = "tenant ids, location ids" if table == LOCATIONS else "event ids, tenant ids, times"
    print(f"{job.label}: fingerprint matches the source files ({parts})")


def load_table(job: TableLoad) -> float:
    """Load one table and check its row count, then its fingerprint. Returns the seconds taken. Raises
    DriverError at the first problem and never loads another table. With --checks-up-to-extract-end
    (`job.upto_ms`) both checks leave out events newer than that time, so rows a live sink writes during the load
    are not counted as the loader's; `rows_before` is then counted again here with the same limit."""
    started = time.monotonic()
    if job.upto_ms is not None:
        job = replace(job, rows_before=count_rows(job.conn, job.table, job.upto_ms))
        print(f"{job.label}: the checks count events up to {converter.format_ms(job.upto_ms)}, the newest among the "
              "converted rows; newer rows (a live sink) are left out")
    fingerprint_before = table_fingerprint(job.conn, job.table, job.upto_ms)
    insert_table(job.settings, job.work_dir, job.table, job.label, job.expected, job.recovery)
    check_row_count(job)
    _check_fingerprint(job, fingerprint_before)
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
