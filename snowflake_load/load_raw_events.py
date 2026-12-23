#!/usr/bin/env python3
"""Load the exported landing events (landing_events.csv) into patient_secure.raw_events.

The exporter (export_snowflake_extracts.py --table landing_events) writes the columns of raw_events:
kafka_topic, kafka_partition, kafka_offset, kafka_timestamp and raw. This script checks the file, checks the
table on the server, gzips the file the way common/load_clickhouse.py expects and runs that loader. raw_events is
a ReplacingMergeTree on (kafka_topic, kafka_partition, kafka_offset), so loading the same rows again does not
leave duplicates once ClickHouse has merged them; the checks therefore count with FINAL.

The connection comes from the environment only, as for load_snowflake_extract.py:

    export CH_HOST=<host>  CH_USER=ps_dev_loader
    export CH_PASSWORD_FILE=<file holding the password>      # or CH_PASSWORD

    python3 load_raw_events.py --input-dir <exported dir> --dry-run     # checks the file and the table, sends nothing
    python3 load_raw_events.py --input-dir <exported dir> --yes         # the real load

This sends real patient data, so nothing is inserted without --yes. Output is counts, topic names and file names
only; ClickHouse error text, which can quote row values, is shown as a mask plus its error code.
"""

import argparse
import collections
import csv
import gzip
import os
import re
import shutil
import sys
import tempfile

import load_snowflake_extract as driver
import repo_guard

csv.field_size_limit(1 << 30)

TABLE = "raw_events"
INPUT_FILE = "landing_events.csv"
WORK_FILE = f"{TABLE}__landing.csv.gz"
LOAD_COLUMNS = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw"]
# Columns the server's table must have (ingest_ts is filled by its default).
TABLE_COLUMNS = {"kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingest_ts", "raw"}
DriverError = driver.DriverError


def read_file(path):
    """(rows per topic, total rows) of the exported file. Raises DriverError if the header is wrong or a row is
    short. Reads the file once and keeps only the counts."""
    per_topic = collections.Counter()
    try:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header != LOAD_COLUMNS:
                raise DriverError(f"{os.path.basename(path)} has the wrong header; expected the columns {LOAD_COLUMNS}. "
                                  "Export it with: export_snowflake_extracts.py --table landing_events")
            for number, row in enumerate(reader, start=2):
                if len(row) != len(LOAD_COLUMNS) or not row[0]:
                    raise DriverError(f"{os.path.basename(path)} line {number}: expected {len(LOAD_COLUMNS)} "
                                      "values and a topic")
                per_topic[row[0]] += 1
    except OSError as error:
        raise DriverError(f"cannot read {path}: {error.strerror}") from None
    except (csv.Error, UnicodeDecodeError) as error:
        raise DriverError(f"{os.path.basename(path)} is not a readable CSV ({type(error).__name__})") from None
    return per_topic, sum(per_topic.values())


def _topic_list(topics):
    for topic in topics:
        if not re.fullmatch(r"[A-Za-z0-9._-]+", topic):
            raise DriverError("the file holds a topic name with unexpected characters")
    return ", ".join(f"'{topic}'" for topic in topics)


def server_counts(conn, topics):
    """Rows per topic in raw_events (FINAL: duplicates of one offset count once), for the given topics."""
    text = driver._query(conn, f"SELECT kafka_topic, count() FROM {driver.DATABASE}.{TABLE} FINAL "
                               f"WHERE kafka_topic IN ({_topic_list(topics)}) GROUP BY kafka_topic FORMAT TSV")
    counts = {}
    for line in text.splitlines():
        topic, _, number = line.partition("\t")
        counts[topic] = int(number)
    return counts


def check_table(conn):
    """Raises DriverError unless the server's raw_events has the columns the export loads."""
    text = driver._query(conn, f"SELECT name FROM system.columns WHERE database = '{driver.DATABASE}' "
                               f"AND table = '{TABLE}' FORMAT TSV")
    names = set(text.split())
    if not names:
        raise DriverError(f"{driver.DATABASE}.{TABLE} has no columns visible to this user: the table does not "
                          "exist, or the user lacks SHOW COLUMNS (or SELECT) on it")
    missing = sorted(TABLE_COLUMNS - names)
    if missing:
        raise DriverError(f"{driver.DATABASE}.{TABLE} lacks the column(s) {missing}")


def check_loaded(expected, before, after):
    """Raises DriverError unless each topic holds at least what the file had, and exactly that when it was empty
    before the load. Returns the per-topic (expected, before, after) for printing."""
    problems = []
    for topic, wanted in sorted(expected.items()):
        had, now = before.get(topic, 0), after.get(topic, 0)
        if now < wanted or (had == 0 and now != wanted):
            problems.append(f"{topic}: the file has {wanted:,} rows, the table held {had:,} before and holds "
                            f"{now:,} now")
    if problems:
        raise DriverError("the table does not hold what the file held:\n  " + "\n  ".join(problems))


def print_plan(expected, before, total):
    print(f"{INPUT_FILE}: {total:,} rows in {len(expected)} topic(s) -> {driver.DATABASE}.{TABLE}")
    for topic, rows in sorted(expected.items()):
        print(f"  {topic}: {rows:,} rows in the file, {before.get(topic, 0):,} already in the table")


def run(args, env):
    if repo_guard.is_inside_repo(args.input_dir):
        raise DriverError("--input-dir is inside the repository; the exports hold real patient data and must stay "
                          "outside it")
    path = os.path.join(args.input_dir, INPUT_FILE)
    if os.path.exists(os.path.join(args.input_dir, "SAMPLE.txt")) and not args.allow_sample:
        raise DriverError("--input-dir holds a sample (SAMPLE.txt), not a full export; use --allow-sample to load "
                          "it anyway")
    settings = driver._connection_settings(env, args)
    expected, total = read_file(path)
    if not total:
        raise DriverError(f"{INPUT_FILE} has no rows")
    conn = driver.load_clickhouse.Connection(settings["host"], settings["port"], settings["user"],
                                             settings["password"], settings["secure"])
    check_table(conn)
    before = server_counts(conn, expected)
    print_plan(expected, before, total)
    if any(before.get(topic) for topic in expected) and not args.allow_nonempty:
        raise DriverError("the table already holds rows for some of these topics. Loading again is safe (duplicates "
                          "merge away) but sends every row again; rerun with --allow-nonempty if that is intended")
    if args.dry_run:
        print("dry run: nothing was sent")
        return
    if not args.yes:
        raise DriverError("this sends real patient data to the server above. Read the plan, then rerun with --yes")
    work_dir = tempfile.mkdtemp(prefix="raw-events-")           # 0700, removed below
    try:
        with open(path, "rb") as source, gzip.open(os.path.join(work_dir, WORK_FILE), "wb") as target:
            shutil.copyfileobj(source, target)
        result = driver._run_loader(settings, work_dir, TABLE, dry_run=False)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    print("\n".join(line for line in result.stdout.splitlines() if "ERROR" not in line))
    if result.returncode != 0:
        raise DriverError(f"loading {TABLE} failed partway: {driver._error_summary(result.stdout + result.stderr)}\n"
                          f"{TABLE} may hold some of the rows. Rerunning is safe: rows with the same topic, partition "
                          "and offset merge into one (rerun with --allow-nonempty).")
    check_loaded(expected, before, server_counts(conn, expected))
    print(f"verified: every topic holds the rows of the file ({total:,} rows)")


def _build_parser():
    ap = argparse.ArgumentParser(description=f"Load {INPUT_FILE} into {driver.DATABASE}.{TABLE}")
    ap.add_argument("--input-dir", required=True, help="the exporter's output directory (outside the repository)")
    ap.add_argument("--port", type=int, default=driver.DEFAULT_HTTPS_PORT, help="ClickHouse HTTPS port")
    ap.add_argument("--no-secure", action="store_true", help="plain HTTP; for tests against a local server only")
    ap.add_argument("--dry-run", action="store_true", help="check the file and the table, send nothing")
    ap.add_argument("--yes", action="store_true", help="required for the real load: this sends real patient data")
    ap.add_argument("--allow-nonempty", action="store_true",
                    help="load even when the table already holds rows for these topics")
    ap.add_argument("--allow-sample", action="store_true", help="load a --limit sample directory")
    return ap


def main(argv=None, env=None):
    args = _build_parser().parse_args(argv)
    try:
        run(args, os.environ if env is None else env)
    except DriverError as error:
        sys.exit(f"ERROR: {error}")


if __name__ == "__main__":
    main()
