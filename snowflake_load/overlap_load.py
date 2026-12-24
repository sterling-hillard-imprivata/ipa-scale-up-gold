"""Loading an extract that overlaps rows ClickHouse already holds: the event-time window, --overlap skip and
replace, the delete, and run_windowed. See the README section 'Overlap with data already in ClickHouse'."""

import json
import os
import shlex
import tempfile
import time
from dataclasses import dataclass, field
from typing import Optional

# ch_access first: it puts ../common on sys.path, where load_clickhouse lives.
from ch_access import (
    CLICKHOUSE_ACCESS_DENIED, DATABASE, DriverError, HERE, check_schema, contains_any, count_rows,
    earliest_event, error_summary, preflight, rows_in_window, run_query,
)
from conversion_report import (
    EVENT_TABLES, IDV_TABLE, LOCATIONS, convert_extract, narrow_to_requested_tables, ordered,
    read_conversion, read_report,
)
from load_steps import TableLoad, dry_run_checks, load_table, progress_label, require_yes

import convert_snowflake_extract as converter
import load_clickhouse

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
BYTES_PER_MB = 1_048_576

OVERLAP_SKIP, OVERLAP_REPLACE = "skip", "replace"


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


@dataclass
class DeleteAccess:
    """The delete user's connection and name, ready for the first delete."""
    conn: object
    user: str


@dataclass
class WindowedRun:
    """Everything one --overlap / --from / --until run knows. run_windowed fills it in step by step, and the helpers
    below take this one object instead of a long list of separate values."""
    args: object
    settings: dict            # the loader user's connection settings
    conn: object              # the loader user's open connection
    window: Window
    work_dir: str             # where the converted files are
    tables: list              # the tables this run handles, in load order
    events: list              # ... without locations: the tables that have an event time
    state: Optional[ServerState] = None          # what ClickHouse held at the preflight
    report: Optional[list] = None                # the converter's report
    expected: Optional[dict] = None              # {table: rows the conversion wrote}
    expected_fp: Optional[dict] = None           # {table: the fingerprint of those rows}
    delete_access: Optional[DeleteAccess] = None   # replace mode only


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
#  6. the delete is a different user, with   delete_user_settings (run before any       test_replace_refuses_to_start_without_a_distinct_delete_user,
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


def _refuse_empty_replacements(run: WindowedRun) -> None:
    """A table the window would be emptied of, with no row of the extract to put back, is almost always a wrong
    window or the wrong files: refuse the whole run before any table is deleted from."""
    empty = [t for t in run.tables if t != LOCATIONS and not run.expected[t] and run.state.rows_in_window[t]]
    if empty and not run.args.allow_empty_replacement:
        raise DriverError(
            f"{', '.join(empty)}: the extract holds no row in the window to replace what ClickHouse has there "
            "(a wrong window or the wrong files?). Nothing was deleted. If deleting without a replacement is "
            "really intended, say so with --allow-empty-replacement.")


def check_delete_grants(delete_conn, tables: list) -> str:
    """Connect as the delete user and check it may ALTER DELETE on each table, before anything is deleted.
    Returns the delete user's name. CHECK GRANT answers 1 when the current user holds the privilege."""
    user = run_query(delete_conn, "SELECT currentUser()")
    for table in tables:
        if table not in EVENT_TABLES:
            raise DriverError(f"{table} is not one of the event tables a replace may delete from; nothing was "
                              "deleted (an internal safeguard: report this)")
        if run_query(delete_conn, f"CHECK GRANT ALTER DELETE ON {DATABASE}.{table}") != "1":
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
        if contains_any(text, CLICKHOUSE_ACCESS_DENIED):
            raise DriverError(f"the delete user {user} may not ALTER DELETE on {DATABASE}.{table}; an admin must "
                              f"GRANT ALTER DELETE ON {DATABASE}.{table} TO {user}") from None
        raise DriverError(f"the delete on {DATABASE}.{table} failed: {error_summary(text)}. Run the same command "
                          f"again for this table (--tables {table}); the delete can be repeated.") from None
    left = rows_in_window(conn, table, window)
    if left:
        raise DriverError(f"{table}: {left:,} rows are still inside the window after the delete. Stopped; nothing "
                          f"was loaded for this table. Run the same command again for this table (--tables {table}); "
                          "if it stops the same way, check SELECT * FROM system.mutations WHERE NOT is_done.")
    print(f"{label}: deleted {found:,} rows; none is left in the window")
    return found


def _connect_for_delete(run: WindowedRun, delete_settings: dict) -> DeleteAccess:
    """Guards 7 and 8: refuse a table with no replacement, then connect as the delete user and check its
    grants on every event table, all before the first delete."""
    _refuse_empty_replacements(run)
    delete_conn = load_clickhouse.Connection(delete_settings["host"], delete_settings["port"],
                                             delete_settings["user"], delete_settings["password"],
                                             delete_settings["secure"], timeout=DELETE_TIMEOUT_SECONDS)
    user = check_delete_grants(delete_conn, run.events)
    print(f"\nthe delete user is {user}; it may ALTER DELETE on the {len(run.events)} tables above")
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
# The overlap run: --overlap skip | replace, or --from/--until alone
# ---------------------------------------------------------------------------

def choose_tables(args, reuse: bool, work_dir: str) -> tuple:
    """(tables to handle, in load order; the reused report or None). The tables come from the reused report, or
    from the mapping and --include/--exclude, narrowed by --tables."""
    report = None
    if reuse:
        report = read_report(work_dir)
        known = sorted({entry["table"] for entry in report} - {IDV_TABLE})
    else:
        known = _selected_tables(args)
    tables = ordered(narrow_to_requested_tables(args.tables, known))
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


def _refuse_tables_that_already_hold_rows(run: WindowedRun) -> None:
    """The duplicate guard. Locations has no event time, so a table that holds rows is refused whatever the
    window. Without --overlap, an event table is refused when it already holds rows inside the window it is
    about to receive; rows outside the window are fine."""
    args, state = run.args, run.state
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
                    "--allow-nonempty" for t in run.events if state.rows_in_window[t] and not args.allow_nonempty]
    if refused:
        raise DriverError("; ".join(refused) + ".")


def _load_in_window_mode(run: WindowedRun) -> list:
    """Per table, in load order: [replace: delete the window] then load, count check, fingerprint check.
    Returns [(table, rows loaded, seconds)]. Stops at the first failure."""
    args, state, expected = run.args, run.state, run.expected
    marker = os.path.join(run.work_dir, IN_PROGRESS_FILE)
    results = []
    for position, table in enumerate(run.tables, 1):
        label = progress_label(position, len(run.tables), table)
        print(f"\n== {table}")
        started = time.monotonic()
        is_event_table = table != LOCATIONS
        rows_before, recovery = state.rows_now[table], None
        if is_event_table and args.overlap == OVERLAP_REPLACE:
            delete_window(run.conn, run.delete_access.conn, table, run.window, run.delete_access.user, label)
            rows_before = count_rows(run.conn, table)
            recovery = _replace_recovery(table)
        if is_event_table and args.overlap == OVERLAP_SKIP:
            recovery = _skip_recovery(table, state.skip_cuts_ms.get(table), marker)
        if is_event_table and not expected[table]:
            print(f"{label}: no converted row in the window; nothing to load")
        else:
            skip_marker = is_event_table and args.overlap == OVERLAP_SKIP
            if skip_marker:
                _write_marker(marker, table, state.skip_cuts_ms.get(table))
            load_table(TableLoad(run.settings, run.conn, run.work_dir, table, label, expected[table],
                                 run.expected_fp[table], rows_before, recovery))
            if skip_marker:
                os.unlink(marker)
        results.append((table, expected[table], time.monotonic() - started))
    return results


def _show_the_windowed_plan(run: WindowedRun) -> None:
    """Print the plan of the mode, then refuse what would duplicate rows. Sends and deletes nothing."""
    converted = [entry for entry in run.report if entry["table"] in run.expected]
    print_plan(converted, run.expected, run.state.rows_now)
    if run.args.overlap == OVERLAP_SKIP:
        print_skip_plan(run.window, run.tables, run.state, run.expected, converted)
    elif run.args.overlap == OVERLAP_REPLACE:
        print_replace_plan(run.settings, run.window, run.tables, run.state, run.expected)
    else:
        print_window_counts(run.window, run.events, run.state)
    _refuse_tables_that_already_hold_rows(run)


def _real_run_command(args) -> str:
    """The command that makes this replace dry run real: the same arguments plus --delete, and
    --reuse-converted because the files were just converted for this window. Passwords are never arguments,
    so none can appear here."""
    given = [arg for arg in getattr(args, "invocation", []) if arg != "--yes"]
    extra = [flag for flag, present in (("--delete", True), ("--reuse-converted", True)) if flag not in given]
    return shlex.join(["python3", "load_snowflake_extract.py", *given, *extra])


def _stop_before_loading(run: WindowedRun) -> bool:
    """The three places a windowed run ends without loading: a dry run, a replace without --delete (the
    preview), and a missing --yes outside replace mode (an error). Returns True when the run is over."""
    args = run.args
    if args.dry_run:
        dry_run_checks(run.settings, run.conn, run.work_dir, run.tables, run.expected_fp)
        print("\ndry run: the files parse, the preflight and the fingerprint query passed. Nothing was sent "
              "and nothing was deleted.")
        return True
    if args.overlap == OVERLAP_REPLACE and not args.delete:
        print("\nNothing was deleted and nothing was loaded. Read the counts above first; the delete has no "
              "undo. To delete those rows and load the replacement, run:\n\n  "
              f"{_real_run_command(args)}")
        return True
    if args.overlap != OVERLAP_REPLACE:      # in replace mode --delete was the go-ahead, given and checked already
        require_yes(args)
    return False


def run_windowed(args, settings: dict, delete_settings: Optional[dict], conn, window: Window) -> tuple:
    """The overlap modes (see the flow overview). Returns (results, work_dir) when rows were loaded, else
    (None, None) for a dry run or a replace preview. Deletes nothing unless --delete passed check_options."""
    _refuse_unfinished_skip_load(args)
    with tempfile.TemporaryDirectory(prefix="snowflake-dry-run-") as trial_dir, \
            tempfile.TemporaryDirectory(prefix="snowflake-cuts-") as cuts_dir:
        work_dir = trial_dir if args.dry_run else args.work_dir
        reuse = args.reuse_converted and not args.dry_run
        tables, report = choose_tables(args, reuse, work_dir)
        run = WindowedRun(args, settings, conn, window, work_dir, tables,
                          events=[t for t in tables if t != LOCATIONS])

        # Skip must survey ClickHouse first (its cuts feed the converter); replace converts first so the
        # replacement exists before anything is deleted. Both surveys are read-only, so one order serves.
        run.state = _survey_server(conn, args.overlap, window, tables, run.events)
        if reuse:
            check_report_window(report, window, args.overlap, run.state.skip_cuts_ms, tables, work_dir)
        else:
            report = _convert_for_window(args, work_dir, window, run.state, cuts_dir)
        expected, run.expected_fp = read_conversion(report, work_dir)
        absent = [t for t in tables if t not in expected]
        if absent:
            raise DriverError(f"{absent} were selected but the conversion wrote no file for them; "
                              f"converted: {sorted(expected)}")
        run.report = report
        run.expected = {t: expected[t] for t in tables}

        _show_the_windowed_plan(run)
        if _stop_before_loading(run):
            return None, None
        if args.overlap == OVERLAP_REPLACE:
            run.delete_access = _connect_for_delete(run, delete_settings)
        print(f"\nloading {len(tables)} tables, one at a time")
        results = _load_in_window_mode(run)
    return results, work_dir
