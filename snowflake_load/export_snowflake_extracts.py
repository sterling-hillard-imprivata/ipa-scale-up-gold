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
import io
import json
import os
import re
import shutil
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
# Lines the snow CLI prints to stdout ahead of the data when it signs in through the browser; they are not rows.
SNOW_BANNERS = (b"Opening in existing browser session.",)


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
        self.extension = "csv"                # set to the --format by main()
        # The Snowflake table is the upper-cased source name, except landing_events, which reads LANDING.EVENTS.
        self.table = entry["table"] if kind == "landing" else self.name.upper()
        self.has_occurred_at = kind not in ("locations", "landing")    # these two are not cut by OCCURRED_AT
        self.entry = entry                    # the landing job reads its topics and columns from here
        # The columns every exported file must have: the check that the export is the table we asked for.
        if kind == "landing":
            self.expected_columns = list(entry["columns"])
        elif kind == "event":
            self.expected_columns = list(metadata_columns)
        elif kind == "idv":
            self.expected_columns = list(conv.IDV_STATUS_COLUMNS)
        else:
            self.expected_columns = list(entry["column_sources"].values())

    @property
    def filename(self):
        return f"{self.name}.{self.extension}"


def build_jobs(mapping, exclude, with_idv, tables=None):
    """The tables to export, chosen with the converter's own selection (same names, same defaults)."""
    landing = mapping["landing_events"]
    # --table: exactly the named tables, nothing else.
    if tables:
        return _jobs_for_tables(mapping, set(tables))
    # Default: the converter's own tables, then the landing table unless --exclude names it.
    # The landing table is export-only: the converter does not know it, so its name never reaches select_tasks.
    chosen = conv.select_tasks(mapping, [], [n for n in exclude if n != landing["source"]], with_idv)
    jobs = [Job(kind, entry, mapping["metadata_sources"]) for kind, entry in chosen]
    if landing["source"] not in exclude:
        jobs.append(Job("landing", landing, mapping["metadata_sources"]))
    return jobs


def _jobs_for_tables(mapping, tables):
    """Exactly the named tables, in the default order. A name is a table's source, its Bronze table or a short
    name; a typo is an error."""
    entries = mapping["entries"]
    # The three tables that are not event-table entries, by the name that selects each.
    singles = {mapping["locations"]["source"]: ("locations", mapping["locations"]),
               mapping["idv"]["source"]: ("idv", mapping["idv"]),
               mapping["landing_events"]["source"]: ("landing", mapping["landing_events"])}
    known = {name for entry in entries for name in conv._names_of(entry)} | set(singles)
    unknown = sorted(tables - known)
    if unknown:
        raise conv.ConversionError(f"unknown table name(s) {unknown}; known: {sorted(known)}")
    # Event tables first, in mapping order, then the single tables.
    chosen = [("event", e) for e in entries if conv._names_of(e) & tables]
    chosen += [pair for name, pair in singles.items() if name in tables]
    return [Job(kind, entry, mapping["metadata_sources"]) for kind, entry in chosen]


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
    """The ' where ...' filter of a job's export and count queries (or '' when there is none)."""
    if job.kind == "landing":
        # Landing table: only the topics in the mapping. They go into SQL, so only safe characters are allowed.
        topics = job.entry["topics"]
        if not topics or not all(repo_guard.TOPIC_NAME.fullmatch(t) for t in topics):
            raise ExportError(f"{job.name}: the topic list in the mapping is empty or has an unsafe name")
        topic_list = ", ".join(f"'{t}'" for t in topics)
        conditions = [f"{job.entry['topic_expression']} in ({topic_list})"]
        # --until cuts on the Kafka time (epoch milliseconds), since this table has no OCCURRED_AT.
        if until:
            until_ms = int(datetime.datetime.strptime(until, "%Y-%m-%d %H:%M:%S")
                           .replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
            conditions.append(f"{job.entry['created_at_ms']} <= {until_ms}")
        return " where " + " and ".join(conditions)
    # Event tables: --until cuts on OCCURRED_AT. locations has no event time, so it is never cut.
    return f" where OCCURRED_AT <= '{until}'" if until and job.has_occurred_at else ""


def select_list(job):
    """`*` for the extract tables; for the landing table the columns the ClickHouse raw_events table takes."""
    if job.kind != "landing":
        return "*"
    return ", ".join(f'{expression} as "{name}"' for name, expression in job.entry["columns"].items())


def table_ref(args, job):
    return f"{args.database}.{job.schema}.{job.table}"


def snow_command(args, query, fmt="csv"):
    return ["snow", "sql", "-c", args.connection, "--role", args.role, "--warehouse", args.warehouse,
            "--format", fmt, "-q", query]


def export_query(args, job):
    """The select that exports a job: its columns, its filter and, for a --limit sample, a row cap."""
    limit = f" limit {args.limit}" if args.limit else ""
    return f"select {select_list(job)} from {table_ref(args, job)}{where_clause(job, args.until)}{limit}"


def count_query(args, job):
    """The row count the export should produce; with --limit, the rows the capped select returns."""
    if args.limit:
        # The same rows the capped export returns: count them through a subquery with the same cap.
        inner = f"select 1 from {table_ref(args, job)}{where_clause(job, args.until)} limit {args.limit}"
        return f"select count(*) from ({inner})"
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
    """Run snow, copying its stdout (bytes) to the open binary file `stdout` without the sign-in banner line
    that snow prints before the data. Returns an object with returncode and stderr (text)."""
    with tempfile.TemporaryFile() as err:          # stderr goes to a file so a full pipe can never block snow
        try:
            proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=err, stdin=subprocess.DEVNULL)
        except FileNotFoundError:
            raise ExportError("the snow CLI was not found on PATH") from None
        with proc.stdout:
            # The first line may be snow's sign-in message, not data: leave out only exactly that line.
            first = proc.stdout.readline()
            if first.rstrip(b"\r\n") not in SNOW_BANNERS:
                stdout.write(first)
            # The rest is the result: copy it through in blocks, never holding the whole export in memory.
            shutil.copyfileobj(proc.stdout, stdout)
        returncode = proc.wait()
        err.seek(0)
        return subprocess.CompletedProcess(command, returncode, None, err.read().decode("utf-8", errors="replace"))


def run_count(args, job):
    """The row count snow reports for the table (with the same filter as the export)."""
    with tempfile.TemporaryFile("w+b") as out:
        done = _run(snow_command(args, count_query(args, job)), out)
        if done.returncode != 0:
            detail = safe_stderr_line(done.stderr)
            raise ExportError(f"{job.name}: the count query failed (snow exit {done.returncode})"
                              + (f": {detail}" if detail else ""))
        out.seek(0)
        rows = [r for r in csv.reader(io.TextIOWrapper(out, encoding="utf-8", errors="replace", newline="")) if r]
    if not rows or len(rows[-1]) != 1 or not rows[-1][0].strip().isdigit():
        raise ExportError(f"{job.name}: the count query did not return a single number")
    return int(rows[-1][0].strip())


def _verify_json(path, job):
    """The row count of a JSON export (a list of row objects); InvalidFile if it is not that or a row lacks a
    column the converter needs. An empty list has no columns to check."""
    # 1. It must parse as JSON (the whole file is read into memory).
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (ValueError, UnicodeDecodeError) as e:
        raise InvalidFile(f"{job.name}: not parseable as UTF-8 JSON ({type(e).__name__})") from None
    # 2. It must be what snow writes: a list of row objects.
    if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
        raise InvalidFile(f"{job.name}: the JSON export is not a list of rows")
    # 3. The first row must have the columns the table is meant to have (an empty list has none to check).
    if data:
        missing = [c for c in job.expected_columns if c not in data[0]]
        if missing:
            raise InvalidFile(f"{job.name}: the rows lack the column(s) {missing} the converter reads")
    return len(data)


def verify_file(path, job):
    """The data rows in a file whose header is the expected one; InvalidFile if it is empty, lacks a column
    the converter needs, or is not CSV (or JSON, for --format json). Counts the way the converter reads the file."""
    if job.extension == "json":
        return _verify_json(path, job)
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
    """Export one table to <output-dir>/<name>.<format>. Returns (status, rows). The final file appears only
    after snow exits 0, the file parses with the expected header and (unless --no-verify) the count matches."""
    final = os.path.join(args.output_dir, job.filename)
    if os.path.exists(final) and not args.force and not args.limit:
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
            done = _run(snow_command(args, export_query(args, job), args.format), out)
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
    exclude = sorted(default_names - exported)
    parts = ["python3", "convert_snowflake_extract.py", "--input-dir", shlex.quote(args.output_dir)]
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
    ap.add_argument("--format", choices=["csv", "json"], default="csv",
                    help="file format (default: csv). The converter reads CSV only, so a json export prints no "
                         "converter command")
    ap.add_argument("--table", nargs="+", default=None, metavar="NAME",
                    help="export only these tables (a table's file name without .csv, e.g. locations, "
                         "id_proofing_inquiries, landing_events); cannot be combined with --exclude")
    ap.add_argument("--limit", type=int, default=None, metavar="N",
                    help="export at most N rows per table: a SAMPLE for trying the pipeline, not an extract to convert "
                         "or load; the files go in a directory of their own")
    ap.add_argument("--exclude", nargs="*", default=[], metavar="NAME", help="do not export these tables")
    ap.add_argument("--no-idv", dest="idv", action="store_false",
                    help="do not export id_proofing_inquiries (exported by default)")
    ap.add_argument("--keep-going", action="store_true", help="after a failed table, continue with the others")
    ap.add_argument("--force", action="store_true", help="export again even if a verified file already exists")
    ap.add_argument("--no-verify", action="store_true",
                    help="skip the count(*) comparison: faster, but a truncated export is no longer detected "
                         "(the header and CSV checks still run)")
    return ap


def _check_options(ap, args):
    """Refuse options that are wrong or contradict each other, before anything is read or created."""
    try:
        validate_identifier("--connection", args.connection, CONNECTION)
        validate_identifier("--database", args.database)
        validate_identifier("--role", args.role)
        validate_identifier("--warehouse", args.warehouse)
        if args.until is not None:
            validate_until(args.until)
    except ValueError as e:
        ap.error(str(e))
    if args.limit is not None and args.limit < 1:
        ap.error("--limit must be a positive number of rows")
    if args.table and args.exclude:
        ap.error("--table selects exactly the named tables; do not combine it with --exclude")
    # A sample and a full export never share a directory, so a sample cannot be mistaken for the real files.
    sample_marker = os.path.join(args.output_dir, repo_guard.SAMPLE_MARKER)
    if os.path.isdir(args.output_dir):
        has_files = any(f.endswith((".csv", ".json")) for f in os.listdir(args.output_dir))
        if args.limit and has_files and not os.path.exists(sample_marker):
            ap.error("--limit writes a sample and would replace full extract files; use a new --output-dir")
        if not args.limit and os.path.exists(sample_marker):
            ap.error(f"--output-dir holds a sample ({repo_guard.SAMPLE_MARKER}); use a new --output-dir for a full export")
    if repo_guard.is_inside_repo(args.output_dir):
        ap.error("--output-dir is inside the repository; the exports hold real patient data and must stay outside it")


def _prepare_output(args, jobs):
    """Create the private output directory, give every job the chosen format, and mark a sample directory."""
    os.makedirs(args.output_dir, mode=0o700, exist_ok=True)
    if os.stat(args.output_dir).st_mode & 0o077:
        print(f"WARNING: {args.output_dir} is readable by other users; the files are 0600 but consider 'chmod 700'.",
              file=sys.stderr)
    args.output_dir = os.path.abspath(args.output_dir)
    for job in jobs:
        job.extension = args.format
    if args.limit:
        with open(os.path.join(args.output_dir, repo_guard.SAMPLE_MARKER), "w", encoding="utf-8") as marker:
            marker.write(f"Sample: at most {args.limit} rows per table. Not an extract; do not convert or load.\n")
        print(f"WARNING: SAMPLE run, at most {args.limit} rows per table; do not convert or load these files.",
              file=sys.stderr)


def _print_header(args, jobs):
    print(f"connection: {args.connection}   database: {args.database}   role: {args.role}   "
          f"warehouse: {args.warehouse}")
    print(f"output: {args.output_dir}   tables: {len(jobs)}   "
          f"cut-off: {args.until + ' UTC (event tables only)' if args.until else 'none (live tables)'}")
    print("If the snow session expires during a long export, re-authenticate and run this again: "
          "verified files are skipped.", flush=True)


def _export_all(args, jobs):
    """Export the jobs one after another. Returns (one result row per job tried, the failure messages). Stops at the
    first failure unless --keep-going."""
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
    return results, failures


def _print_outcome(args, jobs, mapping, results, failures):
    """The summary table and what to do next. Returns the exit status: 1 when any table failed, else 0."""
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
    if args.limit:
        print(f"\nSample written (at most {args.limit} rows per table); no converter command is printed for a sample.")
    elif args.format != "csv":
        print(f"\n{args.format} files written; the converter reads CSV only, so there is no converter command.")
    else:
        print("\nNext step, from this folder:\n  " + next_step_command(args, jobs, mapping))
    return 0


def main(argv=None):
    ap = _build_parser()
    args = ap.parse_args(argv)
    _check_options(ap, args)
    try:
        mapping, _ = conv.load_config(os.path.join(HERE, "snowflake_extract_mapping.json"),
                                      os.path.join(HERE, "bronze_schema.json"))
        jobs = build_jobs(mapping, args.exclude, args.idv, args.table)
    except conv.ConversionError as e:
        sys.exit(f"ERROR: {e}")
    if any(j.name == "patient_audit_consent_saves" for j in jobs):
        print("WARNING: consent saves hold first names, last names and emails of patients.", file=sys.stderr)
    _prepare_output(args, jobs)
    _print_header(args, jobs)
    results, failures = _export_all(args, jobs)
    return _print_outcome(args, jobs, mapping, results, failures)


if __name__ == "__main__":
    sys.exit(main())
