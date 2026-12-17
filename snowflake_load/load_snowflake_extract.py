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

This sends real patient data. Nothing is inserted without --yes. A table that already holds rows is
refused (a rerun would load every row twice, and the loader user cannot TRUNCATE) unless
--allow-nonempty is given. Output is counts, table names and file names only; error text from
ClickHouse, which can quote row values, is shown as a mask plus its error code. See index.md.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# The HTTPS loader is shared with the synthetic-data feature and lives in ../common.
COMMON = os.path.join(os.path.dirname(HERE), "common")
sys.path.insert(0, COMMON)

import fingerprint  # noqa: E402
import load_clickhouse  # noqa: E402
from convert_snowflake_extract import mask  # noqa: E402

DEFAULT_WORK_DIR = os.path.join(tempfile.gettempdir(), "snowflake-bronze-converted")
DATABASE = "patient_secure"

# Locations first: it is reference data the event tables are read against. Then the event tables, the
# large ones (patient audit, activity) before the small. A converted table not listed here (photo_events,
# with --include) loads last.
LOAD_ORDER = ["locations", "patient_audit_events", "activity_events", "data_import_events",
              "face_biometric_events", "configuration_audit_events", "hl7_outbound_events"]

# The same default a trial uses when --dry-run converts without --limit-rows.
DRY_RUN_LIMIT_ROWS = 1000


class DriverError(Exception):
    """A refusal or failure with a message that holds no data value and no secret."""


def _connection_settings(env, args) -> dict:
    missing = [name for name in ("CH_HOST", "CH_USER") if not env.get(name)]
    if missing:
        raise DriverError(f"set {' and '.join(missing)} in the environment")
    if env.get("CH_PASSWORD_FILE"):
        try:
            with open(env["CH_PASSWORD_FILE"], encoding="utf-8") as f:
                password = f.readline().rstrip("\r\n")
        except OSError as e:
            raise DriverError(f"cannot read CH_PASSWORD_FILE: {e.strerror}") from None
    elif "CH_PASSWORD" in env:
        password = env["CH_PASSWORD"]
    else:
        raise DriverError("set CH_PASSWORD_FILE (a file holding the password) or CH_PASSWORD in the environment")
    return {"host": env["CH_HOST"], "user": env["CH_USER"], "password": password,
            "port": args.port, "secure": not args.no_secure}


def _error_summary(text: str) -> str:
    """ClickHouse's error code and name, and the rest of its message only as a mask: the message can
    quote the row that failed."""
    code = re.search(r"Code: (\d+)\. DB::Exception", text)
    name = re.search(r"\(([A-Z_0-9]+)\)\s*(?:\(version|$)", text.strip().splitlines()[0] if text.strip() else "")
    shown = f"ClickHouse error {code.group(1)}" if code else "error"
    if name:
        shown += f" ({name.group(1)})"
    return f"{shown}; message shape {mask(text, 160)}"


def _query(conn, sql) -> str:
    try:
        return conn.query(sql, DATABASE).strip()
    except RuntimeError as e:
        raise DriverError(_error_summary(str(e))) from None


def preflight(conn, tables) -> dict:
    """Connect, then check every target table exists and is readable by this user. Returns
    {table: current row count}. Sends no insert."""
    try:
        version, user = _query(conn, "SELECT version(), currentUser()").split("\t")
    except ValueError:
        raise DriverError("unexpected answer to SELECT version(), currentUser()") from None
    print(f"connected to {conn.host}:{conn.port} as {user}, ClickHouse {version}")
    counts = {}
    for table in tables:
        try:
            counts[table] = int(conn.query(f"SELECT count() FROM {DATABASE}.{table}", DATABASE).strip())
        except RuntimeError as e:
            text = str(e)
            if "Code: 60" in text or "UNKNOWN_TABLE" in text:
                raise DriverError(f"table {DATABASE}.{table} does not exist; apply the migrations first "
                                  "(see the prerequisites in index.md)") from None
            if "Code: 497" in text or "ACCESS_DENIED" in text:
                raise DriverError(f"user {user} cannot SELECT from {DATABASE}.{table}; grant INSERT, SELECT on it") \
                    from None
            raise DriverError(f"cannot read the row count of {DATABASE}.{table}: {_error_summary(text)}") from None
    return counts


def _convert(args, work_dir, limit_rows) -> list:
    cmd = [sys.executable, os.path.join(HERE, "convert_snowflake_extract.py"), "--input-dir", args.input_dir,
           "--output-dir", work_dir, "--jobs", str(args.jobs)]
    if limit_rows:
        cmd += ["--limit-rows", str(limit_rows)]
    for flag, values in (("--include", args.include), ("--exclude", args.exclude)):
        if values:
            cmd += [flag, *values]
    if args.all_config:
        cmd.append("--all-config")
    result = subprocess.run(cmd)
    if result.returncode != 0:
        raise DriverError("the conversion failed (see its message above); nothing was loaded")
    return _read_report(work_dir)


def _read_report(work_dir) -> list:
    path = os.path.join(work_dir, "conversion-report.json")
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        raise DriverError(f"cannot read {path}: {e}; convert first (leave out --reuse-converted)") from None


def expected_rows(report) -> dict:
    """{Bronze table: rows written across its variant files}, leaving out the IDV table, which lives in
    another database and is not loaded by this driver."""
    totals = {}
    for r in report:
        if r["table"] == "idv_proofing_events_silver_mv":
            continue
        totals[r["table"]] = totals.get(r["table"], 0) + r["rows_written"]
    return totals


def expected_fingerprints(report) -> dict:
    """{Bronze table: the fingerprint of the source rows written across its variant files}, read from the
    conversion report. A report made before fingerprints existed is refused rather than loaded unchecked."""
    parts = {}
    for r in report:
        if r["table"] == "idv_proofing_events_silver_mv":
            continue
        if not r.get("fingerprint"):
            raise DriverError(f"{os.path.basename(r['path'])} has no fingerprint in the conversion report; "
                              "convert again (leave out --reuse-converted)")
        try:
            parts.setdefault(r["table"], []).append(fingerprint.Fingerprint.from_dict(r["fingerprint"]))
        except (KeyError, ValueError) as e:
            raise DriverError(f"the fingerprint of {os.path.basename(r['path'])} in the conversion report is "
                              f"unreadable ({e}); convert again") from None
    return {table: fingerprint.sum_of(fps) for table, fps in parts.items()}


def table_fingerprint(conn, table) -> "fingerprint.Fingerprint":
    """The fingerprint of what the table holds now. One scan of the table; needs only SELECT."""
    try:
        text = conn.query(fingerprint.query_for(table), DATABASE)
    except RuntimeError as e:
        text = str(e)
        if "Code: 497" in text or "ACCESS_DENIED" in text:
            raise DriverError(f"the user cannot run the fingerprint query on {DATABASE}.{table}; "
                              "it needs SELECT on the table") from None
        raise DriverError(f"cannot read the fingerprint of {DATABASE}.{table}: {_error_summary(text)}") from None
    try:
        return fingerprint.parse_clickhouse_row(table, text)
    except ValueError as e:
        raise DriverError(f"unexpected answer to the fingerprint query on {DATABASE}.{table}: {e}") from None


def ordered(tables) -> list:
    return [t for t in LOAD_ORDER if t in tables] + sorted(t for t in tables if t not in LOAD_ORDER)


def print_plan(report, expected, before):
    print(f"\n{'table':<30} {'files':>5} {'size MB':>9} {'rows to load':>14} {'rows now':>12}")
    for table in ordered(expected):
        files = [r for r in report if r["table"] == table]
        size = sum(os.path.getsize(r["path"]) for r in files if os.path.exists(r["path"])) / 1_048_576
        print(f"{table:<30} {len(files):>5} {size:>9.1f} {expected[table]:>14,} {before[table]:>12,}")
    print(f"{'TOTAL':<30} {'':>5} {'':>9} {sum(expected.values()):>14,}")


def _run_loader(args, settings, work_dir, table, dry_run) -> subprocess.CompletedProcess:
    cmd = [sys.executable, os.path.join(COMMON, "load_clickhouse.py"), "--host", settings["host"],
           "--port", str(settings["port"]), "--user", settings["user"], "--database", DATABASE,
           "--input-dir", work_dir, "--tables", table]
    if not settings["secure"]:
        cmd.append("--no-secure")
    if dry_run:
        cmd.append("--dry-run")
    # The password reaches the loader through the environment it already reads, never through arguments.
    child_env = {k: v for k, v in os.environ.items() if k != "CH_PASSWORD_FILE"}
    child_env["CH_PASSWORD"] = settings["password"]
    return subprocess.run(cmd, capture_output=True, text=True, env=child_env)


def load_table(args, settings, conn, work_dir, table, expected, before, expected_fp) -> float:
    """Load one table and check its count, then its fingerprint. Returns the seconds taken. Raises
    DriverError at the first problem."""
    started = time.monotonic()
    fp_before = table_fingerprint(conn, table)
    result = _run_loader(args, settings, work_dir, table, dry_run=False)
    # The loader prints file names, event types and row counts. Its error lines can carry ClickHouse's text.
    progress = [line for line in result.stdout.splitlines() if "ERROR" not in line]
    print("\n".join(progress))
    if result.returncode != 0:
        raise DriverError(
            f"loading {table} failed partway: {_error_summary(result.stdout + result.stderr)}\n"
            f"{table} may be partially loaded. Do not rerun blindly: an admin must run "
            f"TRUNCATE TABLE {DATABASE}.{table}, then rerun with --tables {table} (see 'When a load fails' in index.md).")
    after = int(_query(conn, f"SELECT count() FROM {DATABASE}.{table}"))
    loaded = after - before
    if loaded != expected:
        raise DriverError(
            f"{table}: the conversion wrote {expected:,} rows but {DATABASE}.{table} gained {loaded:,} "
            f"(was {before:,}, now {after:,}). Stopped; nothing after this table was loaded. "
            f"An admin should TRUNCATE TABLE {DATABASE}.{table} and rerun with --tables {table}.")
    print(f"  checked: {DATABASE}.{table} gained {loaded:,} rows, as converted")
    wrong = fingerprint.differences(expected_fp, fp_before, table_fingerprint(conn, table))
    if wrong:
        names = ", ".join(fingerprint.LABELS[k] for k in wrong)
        if before:
            cleanup = (f"{DATABASE}.{table} held rows before this load, so TRUNCATE would remove them too; an "
                       "admin must decide which rows to delete")
        else:
            cleanup = f"An admin should TRUNCATE TABLE {DATABASE}.{table}"
        raise DriverError(
            f"{table}: the row count matched but the fingerprint of the loaded rows differs from the source "
            f"files in: {names}. The loaded table does not hold what the extract held. Stopped; nothing after "
            f"this table was loaded. {cleanup}, then find the cause before loading again (see 'When the "
            "fingerprint differs' in the README).")
    parts = "tenant ids, location ids" if table == "locations" else "event ids, tenant ids, times"
    print(f"  fingerprint matches the source files ({parts})")
    return time.monotonic() - started


def _build_parser():
    ap = argparse.ArgumentParser(
        description="Convert Snowflake extracts and load them into patient_secure, table by table. "
                    "Connection: CH_HOST, CH_USER and CH_PASSWORD_FILE or CH_PASSWORD in the environment.")
    ap.add_argument("--input-dir", help="directory holding the extract CSVs (not needed with --reuse-converted)")
    ap.add_argument("--work-dir", default=DEFAULT_WORK_DIR,
                    help=f"where converted files go; real patient data, keep it outside the repository (default: {DEFAULT_WORK_DIR})")
    ap.add_argument("--tables", nargs="*", default=None, metavar="TABLE",
                    help="load only these Bronze tables (to resume after an admin has truncated a failed one)")
    ap.add_argument("--yes", action="store_true", help="required for any insert: this sends real patient data")
    ap.add_argument("--dry-run", action="store_true",
                    help="preflight, a trial conversion and a parse of the converted files; sends nothing")
    ap.add_argument("--allow-nonempty", action="store_true",
                    help="load into a table that already has rows (a rerun would duplicate them)")
    ap.add_argument("--reuse-converted", action="store_true",
                    help="load the files already in --work-dir, with the counts of its conversion-report.json")
    ap.add_argument("--port", type=int, default=8443, help="ClickHouse HTTPS port (default 8443)")
    ap.add_argument("--no-secure", action="store_true", help="plain HTTP; for tests against a local server only")
    ap.add_argument("--include", nargs="*", default=[], metavar="NAME", help="passed to the converter (e.g. consent_saves)")
    ap.add_argument("--exclude", nargs="*", default=[], metavar="NAME", help="passed to the converter")
    ap.add_argument("--all-config", action="store_true", help="passed to the converter")
    ap.add_argument("--jobs", type=int, default=2, help="files the converter converts in parallel (default 2)")
    ap.add_argument("--limit-rows", type=int, default=None, metavar="N",
                    help="convert at most N rows per file (a trial; the counts checked are the trial's)")
    return ap


def run(args, env) -> None:
    settings = _connection_settings(env, args)
    if not args.reuse_converted and not args.input_dir:
        raise DriverError("--input-dir is required unless --reuse-converted is given")
    if "consent_saves" in args.include or "patient_audit_consent_saves" in args.include:
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)
    conn = load_clickhouse.Connection(settings["host"], settings["port"], settings["user"],
                                      settings["password"], settings["secure"])

    work_dir = args.work_dir
    with tempfile.TemporaryDirectory(prefix="snowflake-dry-run-") as trial_dir:
        if args.dry_run:
            work_dir = trial_dir
        if args.reuse_converted and not args.dry_run:
            report = _read_report(work_dir)
        else:
            report = _convert(args, work_dir, args.limit_rows or (DRY_RUN_LIMIT_ROWS if args.dry_run else None))
        expected = expected_rows(report)
        expected_fp = expected_fingerprints(report)
        converted = {os.path.basename(r["path"]) for r in report}
        stale = sorted(f for f in os.listdir(work_dir) if f.endswith(".csv.gz") and f not in converted)
        if stale:
            raise DriverError(f"{work_dir} holds converted files that this conversion did not write ({stale}); "
                              "the loader would load them too. Use an empty --work-dir.")
        if args.tables:
            unknown = sorted(set(args.tables) - set(expected))
            if unknown:
                raise DriverError(f"--tables names {unknown}, which were not converted; converted: {sorted(expected)}")
            expected = {t: n for t, n in expected.items() if t in args.tables}
        tables = ordered(expected)

        print("\npreflight (no inserts)")
        before = preflight(conn, tables)
        nonempty = [t for t in tables if before[t] and not args.allow_nonempty]
        print_plan([r for r in report if r["table"] in expected], expected, before)
        if nonempty:
            raise DriverError(
                f"{', '.join(f'{t} ({before[t]:,} rows)' for t in nonempty)} already hold rows. Loading again "
                "would duplicate them, and the loader user cannot TRUNCATE. If a previous load of that table "
                "failed partway, an admin must TRUNCATE it first; if the rows are meant to stay, "
                "rerun with --allow-nonempty.")

        if args.dry_run:
            for table in tables:
                table_fingerprint(conn, table)      # a permission problem on the aggregate shows up here
                print(f"{table}: fingerprint query ran; expecting {expected_fp[table].values['count']:,} rows")
                result = _run_loader(args, settings, work_dir, table, dry_run=True)
                if result.returncode != 0:
                    raise DriverError(f"the loader could not read the converted files of {table}: "
                                      f"{_error_summary(result.stdout + result.stderr)}")
            print("\ndry run: the trial files parse, the preflight and the fingerprint query passed. Nothing was sent.")
            return
        if not args.yes:
            raise DriverError("this sends real patient data to the server above. Read the plan, then rerun "
                              "with --yes (and --reuse-converted to skip converting again).")

        results = []
        for table in tables:
            print(f"\n== {table}")
            seconds = load_table(args, settings, conn, work_dir, table, expected[table], before[table],
                                 expected_fp[table])
            results.append((table, expected[table], seconds))

    print("\nfinal report (counts only)")
    print(f"{'table':<30} {'rows loaded':>14} {'seconds':>9}")
    for table, rows, seconds in results:
        print(f"{table:<30} {rows:>14,} {seconds:>9.1f}")
    print(f"{'TOTAL':<30} {sum(r for _, r, _ in results):>14,}")
    print("\nNext: an admin runs DROP USER on the loader user; delete the converted files in "
          f"{work_dir} (they hold real patient data).")


def main(argv=None, env=None):
    args = _build_parser().parse_args(argv)
    if args.limit_rows is not None and args.limit_rows < 1:
        sys.exit("ERROR: --limit-rows must be >= 1")
    try:
        run(args, os.environ if env is None else env)
    except DriverError as e:
        sys.exit(f"ERROR: {e}")


if __name__ == "__main__":
    main()
