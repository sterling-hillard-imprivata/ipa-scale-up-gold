#!/usr/bin/env python3
"""Export the Snowflake extract tables to CSV with the `snow` CLI, one file per table.

This replaces running `snow sql ... --format csv -q "select * from <table>" > <table>.csv` by hand. The table list
comes from snowflake_extract_mapping.json, the file the converter reads, so the export and the converter cannot
drift apart. The files this writes are what convert_snowflake_extract.py takes as --input-dir.

    python3 export_snowflake_extracts.py --connection <snow connection> --database <database> --output-dir <dir>
    python3 export_snowflake_extracts.py ... --until '2026-11-17 09:00:00'     # every event table cut at one moment
    python3 export_snowflake_extracts.py ... --exclude consent_saves           # leave a table out

Authentication is the snow CLI's own (it may open a browser); this script never handles a password or token.

The files hold real patient data. They stay outside the repository (an --output-dir inside it is refused), the
directory is created with mode 0700 and the files with 0600, and this script never prints or logs a row value:
only table names, column names, row counts, sizes and seconds.
"""

import argparse
import csv
import datetime
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time

import convert_snowflake_extract as conv
import repo_guard

csv.field_size_limit(1 << 30)

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_ROLE = "PS_ALL_TENANTS"
DEFAULT_WAREHOUSE = "PS_WH_QUERIES"
IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")
CONNECTION = re.compile(r"[A-Za-z0-9_-]+")
UNTIL = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
STDERR_LIMIT = 200


class ExportError(Exception):
    """A table that could not be exported or verified. The message never contains a data value."""


class CountMismatch(ExportError):
    """The file's row count differs from count(*)."""


class InvalidFile(Exception):
    """An exported file whose header is wrong or that does not parse as CSV (never holds a data value)."""


class Job:
    def __init__(self, kind, entry, metadata_columns):
        self.kind = kind                      # "event", "idv", "locations" or "landing"
        self.name = entry["source"]           # also the file base name
        self.schema = entry["snowflake_schema"]
        self.table = entry["table"] if kind == "landing" else self.name.upper()
        self.has_occurred_at = kind not in ("locations", "landing")
        if kind == "landing":
            self.expected_columns = []        # raw landing table: only a non-empty, parseable CSV is checked
        elif kind == "event":
            self.expected_columns = list(metadata_columns)
        elif kind == "idv":
            self.expected_columns = list(conv.IDV_STATUS_COLUMNS)
        else:
            self.expected_columns = list(entry["column_sources"].values())

    @property
    def filename(self):
        return self.name + ".csv"


def build_jobs(mapping, include, exclude, with_idv):
    """The tables to export, chosen with the converter's own selection (same names, same defaults)."""
    landing = mapping["landing_events"]
    # The landing table is export-only: the converter does not know it, so its name never reaches select_tasks.
    chosen = conv.select_tasks(mapping, [n for n in include if n != landing["source"]],
                               [n for n in exclude if n != landing["source"]], with_idv)
    jobs = [Job(kind, entry, mapping["metadata_sources"]) for kind, entry in chosen]
    if landing["source"] not in exclude:
        jobs.append(Job("landing", landing, mapping["metadata_sources"]))
    return jobs


def validate_identifier(label, value, pattern=IDENTIFIER):
    if not pattern.fullmatch(value):
        allowed = "letters, digits, '_' and '-'" if pattern is CONNECTION else "letters, digits and '_'"
        raise ValueError(f"{label} may contain only {allowed}")
    return value


def validate_until(value):
    if not UNTIL.fullmatch(value):
        raise ValueError("--until must look like 'YYYY-MM-DD HH:MM:SS' (UTC)")
    try:
        datetime.datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise ValueError("--until is not a real date and time") from None
    return value


def where_clause(job, until):
    return f" where OCCURRED_AT <= '{until}'" if until and job.has_occurred_at else ""


def table_ref(args, job):
    return f"{args.database}.{job.schema}.{job.table}"


def snow_command(args, query):
    return ["snow", "sql", "-c", args.connection, "--role", args.role, "--warehouse", args.warehouse,
            "--format", "csv", "-q", query]


def export_query(args, job):
    return f"select * from {table_ref(args, job)}{where_clause(job, args.until)}"


def count_query(args, job):
    return f"select count(*) from {table_ref(args, job)}{where_clause(job, args.until)}"


def safe_stderr_line(text):
    """The first line of snow's stderr, only if it cannot be row data: no CSV separators or quotes, short."""
    lines = text.strip().splitlines()
    if not lines:
        return ""
    line = lines[0].strip()
    if len(line) > STDERR_LIMIT or "," in line or '"' in line:
        return "(first line of snow's stderr withheld: it may contain row data)"
    return line


def _run(command, stdout):
    try:
        return subprocess.run(command, stdout=stdout, stderr=subprocess.PIPE, stdin=subprocess.DEVNULL,
                              text=True, errors="replace")
    except FileNotFoundError:
        raise ExportError("the snow CLI was not found on PATH") from None


def run_count(args, job):
    """The row count snow reports for the table (with the same filter as the export)."""
    with tempfile.TemporaryFile("w+", encoding="utf-8") as out:
        done = _run(snow_command(args, count_query(args, job)), out)
        if done.returncode != 0:
            detail = safe_stderr_line(done.stderr)
            raise ExportError(f"{job.name}: the count query failed (snow exit {done.returncode})"
                              + (f": {detail}" if detail else ""))
        out.seek(0)
        rows = [r for r in csv.reader(out) if r]
    if not rows or len(rows[-1]) != 1 or not rows[-1][0].strip().isdigit():
        raise ExportError(f"{job.name}: the count query did not return a single number")
    return int(rows[-1][0].strip())


def verify_file(path, job):
    """The data rows in a file whose header is the expected one; InvalidFile if it is empty, lacks a column
    the converter needs, or is not CSV. Counts the way the converter reads the file."""
    try:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            try:
                header = next(reader)
            except StopIteration:
                raise InvalidFile(f"{job.name}: the export is empty (no header row)") from None
            if not header or not any(h.strip() for h in header):
                raise InvalidFile(f"{job.name}: the header row is empty")
            missing = [c for c in job.expected_columns if c not in header]
            if missing:
                raise InvalidFile(f"{job.name}: the header lacks the column(s) {missing} the converter reads")
            return sum(1 for _ in reader)
    except (csv.Error, UnicodeDecodeError) as e:
        raise InvalidFile(f"{job.name}: not parseable as UTF-8 CSV ({type(e).__name__})") from None


def check_count(args, job, rows):
    expected = run_count(args, job)
    if expected != rows:
        raise CountMismatch(
            f"{job.name}: the file has {rows:,} data rows but count(*) says {expected:,} "
            f"(difference {rows - expected:+,}). The count and the export are separate statements, so a table "
            "that is still receiving events can differ by a few rows; --until makes both cover the same events")
    return expected


def export_one(args, job):
    """Export one table to <output-dir>/<name>.csv. Returns (status, rows). The final file appears only
    after snow exits 0, the file parses with the expected header and (unless --no-verify) the count matches."""
    final = os.path.join(args.output_dir, job.filename)
    if os.path.exists(final) and not args.force:
        try:
            rows = verify_file(final, job)
            if not args.no_verify:
                check_count(args, job, rows)
            return "skipped (verified)", rows
        except InvalidFile as e:
            print(f"  {job.name}: existing file does not verify, exporting again ({e})", flush=True)
        except CountMismatch as e:
            print(f"  {job.name}: existing file does not verify, exporting again ({e})", flush=True)
    fd, temp = tempfile.mkstemp(prefix=f".{job.name}.", suffix=".tmp", dir=args.output_dir)
    try:
        with os.fdopen(fd, "wb") as out:
            done = _run(snow_command(args, export_query(args, job)), out)
        if done.returncode != 0:
            detail = safe_stderr_line(done.stderr)
            raise ExportError(f"{job.name}: snow exited {done.returncode}" + (f": {detail}" if detail else ""))
        try:
            rows = verify_file(temp, job)
        except InvalidFile as e:
            raise ExportError(str(e)) from None
        if not args.no_verify:
            check_count(args, job, rows)
        os.chmod(temp, 0o600)
        os.replace(temp, final)
        return "exported", rows
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def next_step_command(args, jobs, mapping):
    """The converter command that reads exactly the files exported."""
    exported = {j.name for j in jobs} - {mapping["landing_events"]["source"]}   # the converter does not read it
    default_names = {e["source"] for e in mapping["entries"] if e["default"]} | {mapping["locations"]["source"]}
    include = sorted(exported - default_names - {mapping["idv"]["source"]})
    exclude = sorted(default_names - exported)
    parts = ["python3", "convert_snowflake_extract.py", "--input-dir", shlex.quote(args.output_dir)]
    if include:
        parts += ["--include", *include]
    if exclude:
        parts += ["--exclude", *exclude]
    if mapping["idv"]["source"] in exported:
        parts.append("--idv")
    return " ".join(parts)


def print_summary(results):
    width = max(len(r["file"]) for r in results)
    print(f"\n{'file'.ljust(width)}  {'rows':>12}  {'size MB':>9}  {'seconds':>8}  status")
    for r in results:
        print(f"{r['file'].ljust(width)}  {r['rows']:>12,}  {r['mb']:>9.1f}  {r['seconds']:>8.1f}  {r['status']}")


def _build_parser():
    ap = argparse.ArgumentParser(description="Export the Snowflake extract tables to CSV with the snow CLI")
    ap.add_argument("--connection", required=True, metavar="NAME",
                    help="snow connection (snow sql -c); no default, so the environment is chosen on purpose")
    ap.add_argument("--database", required=True, metavar="NAME",
                    help="Snowflake database to read; no default, so dev data is never exported by accident")
    ap.add_argument("--role", default=DEFAULT_ROLE, help=f"snow --role (default: {DEFAULT_ROLE})")
    ap.add_argument("--warehouse", default=DEFAULT_WAREHOUSE, help=f"snow --warehouse (default: {DEFAULT_WAREHOUSE})")
    ap.add_argument("--output-dir", required=True,
                    help="where the CSV files go; must be outside the repository (they hold real patient data)")
    ap.add_argument("--until", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
                    help="UTC; export only events with OCCURRED_AT <= this, so every event table is cut at the same "
                         "moment (not applied to locations, which has no OCCURRED_AT)")
    ap.add_argument("--include", nargs="*", default=[], metavar="NAME",
                    help="also export these tables, which are off by default (same names as the converter)")
    ap.add_argument("--exclude", nargs="*", default=[], metavar="NAME", help="do not export these tables")
    ap.add_argument("--idv", action=argparse.BooleanOptionalAction, default=True,
                    help="export id_proofing_inquiries (default: yes; --no-idv skips it)")
    ap.add_argument("--keep-going", action="store_true", help="after a failed table, continue with the others")
    ap.add_argument("--force", action="store_true", help="export again even if a verified file already exists")
    ap.add_argument("--no-verify", action="store_true",
                    help="skip the count(*) comparison: faster, but a truncated export is no longer detected "
                         "(the header and CSV checks still run)")
    ap.add_argument("--mapping", default=os.path.join(HERE, "snowflake_extract_mapping.json"))
    return ap


def main(argv=None):
    ap = _build_parser()
    args = ap.parse_args(argv)
    try:
        validate_identifier("--connection", args.connection, CONNECTION)
        validate_identifier("--database", args.database)
        validate_identifier("--role", args.role)
        validate_identifier("--warehouse", args.warehouse)
        if args.until is not None:
            validate_until(args.until)
    except ValueError as e:
        ap.error(str(e))
    if repo_guard.is_inside_repo(args.output_dir):
        ap.error("--output-dir is inside the repository; the exports hold real patient data and must stay outside it")
    try:
        mapping, _ = conv.load_config(args.mapping, os.path.join(HERE, "bronze_schema.json"))
        jobs = build_jobs(mapping, args.include, args.exclude, args.idv)
    except conv.ConversionError as e:
        sys.exit(f"ERROR: {e}")
    if "consent_saves" in args.include:
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)

    os.makedirs(args.output_dir, mode=0o700, exist_ok=True)
    if os.stat(args.output_dir).st_mode & 0o077:
        print(f"WARNING: {args.output_dir} is readable by other users; the files are 0600 but consider 'chmod 700'.",
              file=sys.stderr)
    args.output_dir = os.path.abspath(args.output_dir)

    print(f"connection: {args.connection}   database: {args.database}   role: {args.role}   "
          f"warehouse: {args.warehouse}")
    print(f"output: {args.output_dir}   tables: {len(jobs)}   "
          f"cut-off: {args.until + ' UTC (event tables only)' if args.until else 'none (live tables)'}")
    print("If the snow session expires during a long export, re-authenticate and run this again: "
          "verified files are skipped.", flush=True)

    results, failures = [], []
    for job in jobs:
        started = time.monotonic()
        print(f"{job.name} <- {table_ref(args, job)} ...", flush=True)
        try:
            status, rows = export_one(args, job)
        except ExportError as e:
            status, rows = "FAILED", 0
            failures.append(str(e))
            print(f"  ERROR: {e}", file=sys.stderr, flush=True)
        path = os.path.join(args.output_dir, job.filename)
        mb = os.path.getsize(path) / 1e6 if status != "FAILED" else 0.0
        results.append({"file": job.filename, "rows": rows, "mb": mb, "seconds": time.monotonic() - started,
                        "status": status})
        if status == "FAILED" and not args.keep_going:
            break
    print_summary(results)
    if args.no_verify:
        print("\nNOTE: --no-verify was used; row counts were not compared with count(*).")
    if len(results) < len(jobs):
        print(f"\nStopped at the first failure; {len(jobs) - len(results)} table(s) not attempted "
              "(--keep-going continues past failures).")
    if failures:
        print(f"\n{len(failures)} table(s) failed; fix them, then run the same command again "
              "(verified files are skipped).", file=sys.stderr)
        return 1
    print("\nNext step, from this folder:\n  " + next_step_command(args, jobs, mapping))
    return 0


if __name__ == "__main__":
    sys.exit(main())
