"""Loading landing_events.csv (from the exporter) into patient_secure.raw_events, unconverted."""

import collections
import contextlib
import csv
import gzip
import os
import shutil
import tempfile
import time
from dataclasses import dataclass

# ch_access first: it puts ../common on sys.path, where load_clickhouse lives.
from ch_access import DATABASE, DriverError, _error_summary, _query
import load_steps
from load_steps import _insert_table, _progress_label, _require_yes

import repo_guard

# ---------------------------------------------------------------------------
# raw_events: the landing events, loaded as they were exported
#
# landing_events.csv (from export_snowflake_extracts.py) already has the columns of patient_secure.raw_events, so it
# is loaded without converting it. It has no event time, so there is no window, overlap or fingerprint. raw_events
# is a ReplacingMergeTree: a message loaded twice becomes one row after a merge, so the checks count per topic
# with FINAL.
# ---------------------------------------------------------------------------

RAW_EVENTS = "raw_events"                     # the ClickHouse table, and the name --tables / --exclude use for it
RAW_EVENTS_FILE = "landing_events.csv"        # the exporter's file for it, in --input-dir
RAW_EVENTS_COLUMNS = ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw"]
# What the server's table must have (ingest_ts is filled by its default).
RAW_EVENTS_TABLE_COLUMNS = frozenset(RAW_EVENTS_COLUMNS) | {"ingest_ts"}
RAW_EVENTS_NAMES = (RAW_EVENTS, "landing_events")      # --exclude takes either


@dataclass
class RawEventsPlan:
    """What prepare_raw_events learned, and what the load and its checks need afterwards."""
    path: str           # the exported file
    per_topic: dict     # rows of the file per topic
    total: int          # rows of the file
    before: dict        # rows per topic already in raw_events before the load


def read_raw_events_file(path: str) -> tuple:
    """(rows per topic, total rows) of the exported file. Raises DriverError if the header is wrong or a row is
    short. Keeps only the counts."""
    per_topic = collections.Counter()
    name = os.path.basename(path)
    try:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            # The header must be exactly the raw_events columns, in order: the loader inserts by these names.
            if next(reader, None) != RAW_EVENTS_COLUMNS:
                raise DriverError(f"{name} has the wrong header; expected the columns {RAW_EVENTS_COLUMNS}. Export "
                                  "it with: export_snowflake_extracts.py --table landing_events")
            # One pass over the file: every row must have all five values and a topic; only the counts are kept.
            for number, row in enumerate(reader, start=2):
                if len(row) != len(RAW_EVENTS_COLUMNS) or not row[0]:
                    raise DriverError(f"{name} line {number}: expected {len(RAW_EVENTS_COLUMNS)} values and a topic")
                per_topic[row[0]] += 1
    # A missing file or bad CSV becomes a DriverError that names the file and never quotes a row.
    except OSError as error:
        raise DriverError(f"cannot read {path}: {error.strerror}") from None
    except (csv.Error, UnicodeDecodeError) as error:
        raise DriverError(f"{name} is not a readable CSV ({type(error).__name__})") from None
    return dict(per_topic), sum(per_topic.values())


def _topic_list(topics) -> str:
    """The topics as a quoted SQL list. The names come from the file, so only safe characters are allowed."""
    if not all(repo_guard.TOPIC_NAME.fullmatch(topic) for topic in topics):
        raise DriverError(f"{RAW_EVENTS_FILE} holds a topic name with unexpected characters")
    return ", ".join(f"'{topic}'" for topic in topics)


def raw_events_counts(conn, topics) -> dict:
    """Rows per topic in raw_events (FINAL: copies of one offset count once), for the given topics."""
    text = _query(conn, f"SELECT kafka_topic, count() FROM {DATABASE}.{RAW_EVENTS} FINAL "
                        f"WHERE kafka_topic IN ({_topic_list(topics)}) GROUP BY kafka_topic FORMAT TSV")
    # Each answer line is "<topic><TAB><count>"; a topic with no rows has no line.
    counts = {}
    for line in text.splitlines():
        topic, _, number = line.partition("\t")
        counts[topic] = int(number)
    return counts


def check_raw_events_table(conn) -> None:
    """Raises DriverError unless the server's raw_events has the columns the export loads."""
    names = set(_query(conn, f"SELECT name FROM system.columns WHERE database = '{DATABASE}' "
                             f"AND table = '{RAW_EVENTS}' FORMAT TSV").split())
    # No columns at all means the table is missing or this user may not look at it.
    if not names:
        raise DriverError(f"{DATABASE}.{RAW_EVENTS} has no columns visible to this user: the table does not exist, "
                          "or the user lacks SHOW COLUMNS (or SELECT) on it")
    # The table exists but is not the shape the export fills.
    missing = sorted(RAW_EVENTS_TABLE_COLUMNS - names)
    if missing:
        raise DriverError(f"{DATABASE}.{RAW_EVENTS} lacks the column(s) {missing}")


def _holds_sample(args) -> bool:
    """True when --input-dir is a --limit sample (it has the exporter's marker) and --allow-sample was not given."""
    return os.path.exists(os.path.join(args.input_dir, repo_guard.SAMPLE_MARKER)) and not args.allow_sample


@dataclass
class RawEventsChoice:
    load: bool          # raw_events is loaded in this run
    only: bool          # ... and nothing else is (--tables raw_events alone)
    tables: list        # --tables without raw_events: what the converter and the Bronze load get
    exclude: list       # --exclude without the raw_events names, which the converter does not know
    note: str = ""      # why landing_events.csv is in --input-dir but left out


def choose_raw_events(args, window) -> RawEventsChoice:
    """Decide whether this run loads raw_events. `--tables raw_events` asks for it; a run without --tables loads it
    when landing_events.csv is in --input-dir, unless --exclude names it. Changes nothing in `args`."""
    # Split the raw_events names out of --exclude and --tables: the converter and the Bronze load do not know them.
    excluded = any(name in RAW_EVENTS_NAMES for name in args.exclude)
    exclude = [name for name in args.exclude if name not in RAW_EVENTS_NAMES]
    named = RAW_EVENTS in (args.tables or [])
    tables = [name for name in args.tables if name != RAW_EVENTS] if args.tables else args.tables

    # Asked for by name: load it, unless the options contradict that.
    if named and excluded:
        raise DriverError(f"{RAW_EVENTS} is both in --tables and in --exclude")
    if named and (args.overlap or window.given):
        raise DriverError(f"{RAW_EVENTS} has no event time, so it cannot be loaded with --overlap, --from or --until; "
                          f"load it in a run of its own: --tables {RAW_EVENTS}")
    if named:
        return RawEventsChoice(True, not tables, tables, exclude)

    # Not asked for: load it by default only when the file is there, nothing excludes it and --tables is not given.
    present = bool(args.input_dir) and os.path.exists(os.path.join(args.input_dir, RAW_EVENTS_FILE))
    if not present or excluded or args.tables:
        return RawEventsChoice(False, False, tables, exclude)
    # The file is there but this run cannot take it (a window, or a sample directory): say so instead of loading.
    left_out = f"{RAW_EVENTS_FILE} is in {args.input_dir} but is not loaded: "
    if args.overlap or window.given:
        note = left_out + f"{RAW_EVENTS} has no event time, so it cannot be loaded with --overlap, --from or --until. " \
                          f"Load it on its own: --tables {RAW_EVENTS}"
    elif _holds_sample(args):
        note = left_out + f"the directory holds a sample ({repo_guard.SAMPLE_MARKER}); add --allow-sample to load it"
    else:
        return RawEventsChoice(True, False, tables, exclude)
    return RawEventsChoice(False, False, tables, exclude, note)


def prepare_raw_events(args, conn) -> RawEventsPlan:
    """Check the file and the server's table and print the plan. Runs before any conversion. Sends nothing."""
    # 1. A --limit sample is for trying the pipeline, not for loading, unless --allow-sample says otherwise.
    if _holds_sample(args):
        raise DriverError(f"{args.input_dir} holds a sample ({repo_guard.SAMPLE_MARKER}), not a full export; add "
                          "--allow-sample to load it anyway")
    # 2. Read the file once: the rows per topic are what the load is checked against afterwards.
    path = os.path.join(args.input_dir, RAW_EVENTS_FILE)
    per_topic, total = read_raw_events_file(path)
    if not total:
        raise DriverError(f"{RAW_EVENTS_FILE} has no rows")
    # 3. Look at the server's table: it has the columns, and what it already holds for these topics.
    check_raw_events_table(conn)
    before = raw_events_counts(conn, per_topic)
    # 4. Show the plan: rows in the file and rows already in the table, per topic.
    print(f"\n{RAW_EVENTS_FILE}: {total:,} rows in {len(per_topic)} topic(s) -> {DATABASE}.{RAW_EVENTS}")
    for topic, rows in sorted(per_topic.items()):
        print(f"  {topic}: {rows:,} rows in the file, {before.get(topic, 0):,} already in the table")
    # 5. Rows already there are safe to load over (copies of a message merge), but it is a choice: ask for it.
    if any(before.get(topic) for topic in per_topic) and not args.allow_nonempty:
        raise DriverError("the table already holds rows for some of these topics. Loading again is safe (copies of "
                          "one message merge into one row) but sends every row again; rerun with --allow-nonempty "
                          "if that is intended")
    return RawEventsPlan(path, per_topic, total, before)


def check_raw_events_loaded(plan: RawEventsPlan, after: dict) -> None:
    """Raises DriverError unless each topic holds at least the file's rows, and exactly them when it was empty."""
    # A topic fails when it holds fewer rows than the file, or, if it was empty before, any number but the file's.
    problems = [f"{topic}: the file has {wanted:,} rows, the table held {plan.before.get(topic, 0):,} before and "
                f"holds {after.get(topic, 0):,} now"
                for topic, wanted in sorted(plan.per_topic.items())
                if after.get(topic, 0) < wanted or (not plan.before.get(topic) and after.get(topic, 0) != wanted)]
    if problems:
        raise DriverError("the table does not hold what the file held:\n  " + "\n  ".join(problems))


@contextlib.contextmanager
def _gzipped_copy(plan: RawEventsPlan):
    """A private directory holding the file gzipped under the name common/load_clickhouse.py loads; removed after.
    Level 1: the loader reads it straight back, so speed matters more than size."""
    # common/load_clickhouse.py loads "<table>__<name>.csv.gz" files from a directory; make that from the export.
    with tempfile.TemporaryDirectory(prefix="raw-events-") as work_dir:
        target_path = os.path.join(work_dir, f"{RAW_EVENTS}__landing.csv.gz")
        with open(plan.path, "rb") as source, gzip.open(target_path, "wb", compresslevel=1) as target:
            shutil.copyfileobj(source, target)
        yield work_dir


def dry_run_raw_events(settings: dict, plan: RawEventsPlan) -> None:
    """Let the loader parse the file without sending it."""
    with _gzipped_copy(plan) as work_dir:
        result = load_steps._run_loader(settings, work_dir, RAW_EVENTS, dry_run=True)
    if result.returncode != 0:
        raise DriverError(f"the loader could not read {RAW_EVENTS_FILE}: {_error_summary(result.stdout + result.stderr)}")
    print(f"{RAW_EVENTS}: the loader parsed {plan.total:,} rows")


def load_raw_events(settings: dict, conn, plan: RawEventsPlan, position: int, total_tables: int) -> float:
    """Load the file into raw_events and check the per-topic counts. Returns the seconds taken."""
    started = time.monotonic()
    # Insert: the loader sends the file to ClickHouse in chunks; a failure says that a rerun is safe.
    with _gzipped_copy(plan) as work_dir:
        _insert_table(settings, work_dir, RAW_EVENTS, _progress_label(position, total_tables, RAW_EVENTS), plan.total,
                      f"Rerunning is safe (copies of one message merge into one row): rerun with --tables {RAW_EVENTS} "
                      "--allow-nonempty.")
    # Check: count per topic again and compare with the file.
    check_raw_events_loaded(plan, raw_events_counts(conn, plan.per_topic))
    print(f"{RAW_EVENTS}: every topic holds the rows of the file ({plan.total:,} rows)")
    return time.monotonic() - started


def load_raw_events_step(args, settings: dict, conn, plan: RawEventsPlan, results: list) -> None:
    """A dry run only lets the loader parse the file; a real run loads it and adds its row to `results`."""
    if args.dry_run:
        dry_run_raw_events(settings, plan)
        return
    _require_yes(args)
    position = len(results) + 1
    seconds = load_raw_events(settings, conn, plan, position, position)
    results.append((RAW_EVENTS, plan.total, seconds))
