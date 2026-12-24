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

Where the code lives
--------------------
    load_snowflake_extract.py  this file: the command line, the plain run and the final report
    ch_access.py               the connection from the environment, error text, row counts, schema check, fingerprint query
    conversion_report.py       running the converter and reading its report (rows and fingerprints expected per table)
    load_steps.py              loading one table through common/load_clickhouse.py and checking its count and fingerprint
    overlap_load.py            the event-time window, --overlap skip and replace, the delete, run_windowed
    raw_events_load.py         landing_events.csv into patient_secure.raw_events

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
        environment            read_password, connection_settings, delete_user_settings
        options                check_options, Window (a malformed or reversed window), run (missing --input-dir)
        server answers         run_query, preflight, check_schema, table_fingerprint, earliest_event, check_delete_grants
        the conversion         convert_extract, read_report, expected_fingerprints,
                               _refuse_files_the_conversion_did_not_write, check_report_window
        the plan               narrow_to_requested_tables, _refuse_tables_that_already_hold_rows,
                               require_yes, _refuse_empty_replacements
        delete and load        delete_window, load_table (loader failure, count mismatch, fingerprint
                               mismatch), _refuse_unfinished_skip_load
    converter.ConversionError  raised inside the converter; the driver turns the ones it triggers itself
                               (window_bounds, load_config, select_tasks) into DriverError.
    RuntimeError               raised by load_clickhouse.Connection for any failed request; never allowed to
                               escape: every call goes through run_query or is caught next to the call.
"""

import argparse
import os
import sys
import tempfile
from typing import Optional

# ch_access comes first: it puts ../common on sys.path, where load_clickhouse lives.
from ch_access import (
    DriverError, check_schema, connection_settings, count_rows, delete_user_settings, preflight,
)
from conversion_report import (
    LOCATIONS, convert_extract, narrow_to_requested_tables, ordered, read_conversion, read_report,
)
from load_steps import TableLoad, dry_run_checks, load_table, progress_label, require_yes
from overlap_load import (
    OVERLAP_REPLACE, OVERLAP_SKIP, check_options, choose_tables, print_plan, run_windowed,
)
from raw_events_load import (
    RAW_EVENTS, RAW_EVENTS_FILE, choose_raw_events, load_raw_events_step, prepare_raw_events,
)
import fingerprint  # noqa: E402
import load_clickhouse  # noqa: E402
import repo_guard  # noqa: E402

DEFAULT_WORK_DIR = os.path.join(tempfile.gettempdir(), "snowflake-bronze-converted")
DEFAULT_HTTPS_PORT = 8443
DEFAULT_CONVERTER_JOBS = 2

# The trial a plain --dry-run converts when --limit-rows is not given.
DRY_RUN_LIMIT_ROWS = 1000
CONSENT_SAVE_NAMES = ("consent_saves", "patient_audit_consent_saves")


# ---------------------------------------------------------------------------
# The plain run: no --overlap, --from or --until
# ---------------------------------------------------------------------------

def _plain_report(args, work_dir: str) -> list:
    """The report of the files to load: read from the reused work directory, or converted now (a trial of
    DRY_RUN_LIMIT_ROWS rows per file for a dry run without --limit-rows)."""
    if args.reuse_converted and not args.dry_run:
        report = read_report(work_dir)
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
        planned, _ = choose_tables(args, args.reuse_converted and not args.dry_run, work_dir)
        print("\npreflight (no inserts)")
        preflight(conn, planned)
        check_schema(conn, planned)
        report = _plain_report(args, work_dir)
        expected, expected_fp = read_conversion(report, work_dir)
        tables = ordered(narrow_to_requested_tables(args.tables, expected))
        expected = {t: expected[t] for t in tables}

        # Counted again: the conversion may have taken long enough for the tables to change.
        rows_now = {t: count_rows(conn, t) for t in tables}
        print_plan([entry for entry in report if entry["table"] in expected], expected, rows_now)
        _refuse_nonempty_tables(args, tables, rows_now)

        if args.dry_run:
            dry_run_checks(settings, conn, work_dir, tables, expected_fp)
            print("\ndry run: the trial files parse, the preflight and the fingerprint query passed. Nothing was sent.")
            return None
        require_yes(args)

        print(f"\nloading {len(tables)} tables, one at a time")
        results = []
        for position, table in enumerate(tables, 1):
            print(f"\n== {table}")
            upto_ms = None
            if args.checks_up_to_extract_end and table != LOCATIONS:
                upto_ms = fingerprint.upper_bound_ms(expected_fp[table])
            seconds = load_table(TableLoad(settings, conn, work_dir, table, progress_label(position, len(tables), table),
                                           expected[table], expected_fp[table], rows_now[table], upto_ms=upto_ms))
            results.append((table, expected[table], seconds))
    return results, work_dir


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
    settings = connection_settings(env, args)
    delete_settings = delete_user_settings(env, settings) if args.delete else None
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
