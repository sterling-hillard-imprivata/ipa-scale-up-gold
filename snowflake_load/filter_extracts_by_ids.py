#!/usr/bin/env python3
"""
Write copies of the Snowflake extracts without the events ClickHouse already holds.

Reads every event id (metadata_eventId) of the Bronze tables the default sources feed, then rewrites each extract
CSV into --output-dir without the rows whose EVENT_ID is among them. The files keep their names and header, so
load_snowflake_extract.py can read them as --input-dir. No time window, no cuts: a row is kept if and only if
ClickHouse lacks its id.

Load the result WITHOUT --overlap, and with --allow-nonempty (the tables already hold rows; this script is what
keeps the load from duplicating them):

    python3 load_snowflake_extract.py --input-dir <output-dir> --allow-nonempty --work-dir <dir> ...

Safety check before anything is published: for every file, the rows dropped (ids found in ClickHouse) must be at
least --min-match of the ClickHouse rows of that file's variant up to the file's last event time. If the ids do
not match in format, almost nothing is dropped, the check fails, and the output is deleted: loading it would
duplicate every row ClickHouse has. Output files appear under their final names only after every check passed.

Not handled: an id that appears twice inside one extract is kept twice (it is a duplicate in Snowflake).
Nothing here deletes or changes ClickHouse. The output holds real patient data: it must be outside this
repository (refused otherwise), the directory is created 0700 and the files 0600. Delete it after the load.

Needs the same environment as overlap_report.py: CH_HOST, CH_USER, CH_PASSWORD_FILE (or CH_PASSWORD).

    python3 filter_extracts_by_ids.py --input-dir <extracts> --output-dir <new dir outside the repo> [--jobs 4]
    python3 filter_extracts_by_ids.py --self-test
"""

import argparse
import csv
import json
import multiprocessing
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

from overlap_report import DB, DEFAULT_MAPPING, ReportError, ch_query, to_ms

csv.field_size_limit(sys.maxsize)
REPO = Path(__file__).resolve().parent.parent
# {bronze table: set of event ids in ClickHouse}. Module level on purpose: the worker processes are forked after it
# is filled and share the memory, instead of each receiving a copy.
IDS = {}


def fetch_ids(tables):
    for t in tables:
        text = ch_query(
            f"SELECT metadata_eventId FROM {DB}.{t} FORMAT TSV", f"{DB}.{t} event ids"
        )
        IDS[t] = set(text.splitlines())
        print(f"{t}: {len(IDS[t]):,} event ids in ClickHouse", flush=True)


def filter_file(job):
    """Rewrite one extract without the rows whose id is in IDS[table]; returns its counts. The output is a hidden
    .partial file until the caller has checked the counts."""
    table, src, dst = job
    ids = IDS[table]
    rows = dropped = 0
    max_ts = ""
    lens = set()
    partial = dst.with_name(f".{dst.name}.partial")
    fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with (
        src.open(newline="", encoding="utf-8") as fin,
        os.fdopen(fd, "w", newline="", encoding="utf-8") as fout,
    ):
        reader = csv.reader(fin)
        writer = csv.writer(fout, lineterminator="\n")
        header = next(reader, None)
        if not header:
            raise ReportError(f"{src.name} is empty")
        for col in ("EVENT_ID", "OCCURRED_AT"):
            if col not in header:
                raise ReportError(f"{src.name}: column {col} missing from the header")
        id_at, time_at = header.index("EVENT_ID"), header.index("OCCURRED_AT")
        writer.writerow(header)
        for n, row in enumerate(reader, 2):
            if len(row) != len(header):
                raise ReportError(
                    f"{src.name} row {n}: {len(row)} fields, the header has {len(header)}"
                )
            rows += 1
            lens.add(len(row[id_at]))
            if row[time_at] > max_ts:  # ISO timestamps of one format sort in time order
                max_ts = row[time_at]
            if row[id_at] in ids:
                dropped += 1
            else:
                writer.writerow(row)
    return {
        "table": table,
        "name": src.name,
        "partial": partial,
        "final": dst,
        "rows": rows,
        "dropped": dropped,
        "max_ts": max_ts,
        "id_lengths": sorted(lens),
    }


def check_match(result, variant, min_match):
    """Raise unless enough of the ClickHouse rows of this file's variant were found among the extract's ids."""
    if not result["max_ts"]:
        return f"{result['name']}: no rows"
    max_ms = to_ms(result["max_ts"], result["name"])
    sql = (
        f"SELECT count() FROM {DB}.{result['table']} WHERE metadata_actionType = '{variant}' "
        f"AND metadata_occurredAt <= {max_ms}"
    )
    expected = int(ch_query(sql, f"{DB}.{result['table']} count").strip())
    if expected == 0:
        return f"{result['name']}: ClickHouse holds no {variant} rows up to the extract's last event; nothing to match"
    ratio = result["dropped"] / expected
    if ratio < min_match:
        raise ReportError(
            f"{result['name']}: only {result['dropped']:,} extract rows have an id ClickHouse holds, but ClickHouse "
            f"has {expected:,} {variant} rows up to the extract's last event ({ratio:.1%}, below {min_match:.0%}). "
            f"The ids may not match in format (id lengths in the extract: {result['id_lengths']}). Nothing was "
            "written; loading this would duplicate rows."
        )
    return f"{result['name']}: {result['dropped']:,} of {expected:,} ClickHouse {variant} rows found ({ratio:.1%})"


def run(args):
    entries = [
        e
        for e in json.loads(Path(args.mapping).read_text(encoding="utf-8"))["entries"]
        if e.get("default") and (not args.only_table or e["bronze_table"] in args.only_table)
    ]
    if not entries:
        raise ReportError(f"--only-table {args.only_table} matches no table in the mapping")
    for e in entries:
        for field in ("bronze_table", "variant"):
            if not re.fullmatch(r"\w+", e[field]):
                raise ReportError(f"unexpected {field} in the mapping: {e[field]!r}")
    src_dir, out_dir = Path(args.input_dir), Path(args.output_dir).resolve()
    if out_dir == REPO or REPO in out_dir.parents:
        raise ReportError(
            f"--output-dir {out_dir} is inside the repository; the files hold real patient data"
        )
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ReportError(f"--output-dir {out_dir} is not empty")
    missing = [
        e["source"] for e in entries if not (src_dir / (e["source"] + ".csv")).exists()
    ]
    if missing:
        raise ReportError(f"extract file(s) not found in {src_dir}: {missing}")
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

    fetch_ids(sorted({e["bronze_table"] for e in entries}))
    variants = {e["source"] + ".csv": e["variant"] for e in entries}
    jobs = [
        (
            e["bronze_table"],
            src_dir / (e["source"] + ".csv"),
            out_dir / (e["source"] + ".csv"),
        )
        for e in entries
    ]
    results = []
    try:
        with multiprocessing.get_context("fork").Pool(args.jobs) as pool:
            for result in pool.imap_unordered(filter_file, jobs):
                results.append(result)
                to_load = result["rows"] - result["dropped"]
                print(
                    f"{result['name']:<52}{result['rows']:>14,} rows{result['dropped']:>14,} already in ClickHouse"
                    f"{to_load:>14,} to load",
                    flush=True,
                )
        for result in sorted(results, key=lambda r: r["name"]):
            print(check_match(result, variants[result["name"]], args.min_match))
    except BaseException:
        for result in results:
            result["partial"].unlink(missing_ok=True)
        for leftover in out_dir.glob(".*.partial"):
            leftover.unlink(missing_ok=True)
        raise
    for result in results:
        result["partial"].rename(result["final"])
    locations = src_dir / "locations.csv"
    if locations.exists():
        shutil.copyfile(locations, out_dir / "locations.csv")
        (out_dir / "locations.csv").chmod(0o600)
    print(f"\nwrote {len(results)} filtered extracts to {out_dir}. Next:")
    print(
        f"  python3 load_snowflake_extract.py --input-dir {out_dir} --allow-nonempty "
        "--work-dir <empty dir outside the repo> --jobs 4"
    )


def self_test():
    with tempfile.TemporaryDirectory() as d:
        src = Path(d) / "a.csv"
        with src.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["EVENT_ID", "OCCURRED_AT", "NOTE"])
            w.writerows(
                [
                    ["id-1", "2026-10-01 00:00:00", "keep, comma"],
                    ["id-2", "2026-10-02 00:00:00", "already there"],
                    ["id-3", "2026-10-03 00:00:00", "multi\nline  "],
                ]
            )
        IDS["t"] = {"id-2"}
        result = filter_file(("t", src, Path(d) / "out.csv"))
        assert (result["rows"], result["dropped"], result["max_ts"]) == (
            3,
            1,
            "2026-10-03 00:00:00",
        ), result
        got = list(csv.reader(result["partial"].open(newline="")))
        assert got == [
            ["EVENT_ID", "OCCURRED_AT", "NOTE"],
            ["id-1", "2026-10-01 00:00:00", "keep, comma"],
            ["id-3", "2026-10-03 00:00:00", "multi\nline  "],
        ], got
        assert oct(result["partial"].stat().st_mode & 0o777) == "0o600"
        # a file whose ids all differ in format drops nothing
        IDS["t"] = {"ID-1", "ID-2", "ID-3"}
        result = filter_file(("t", src, Path(d) / "out2.csv"))
        assert result["dropped"] == 0 and result["id_lengths"] == [4], result
    print("self-test ok")


def main(argv=None):
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--input-dir")
    p.add_argument("--output-dir")
    p.add_argument("--mapping", default=str(DEFAULT_MAPPING))
    p.add_argument("--jobs", type=int, default=4, help="files filtered in parallel")
    p.add_argument(
        "--min-match",
        type=float,
        default=0.99,
        help="smallest share of ClickHouse's rows (per file's variant) that must be found among the extract's ids",
    )
    p.add_argument(
        "--only-table",
        nargs="+",
        metavar="TABLE",
        help="filter only the extracts of these Bronze tables (for example configuration_audit_events)",
    )
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args(argv)
    if not args.self_test and not (args.input_dir and args.output_dir):
        p.error("--input-dir and --output-dir are required")
    try:
        if args.self_test:
            self_test()
        else:
            run(args)
    except ReportError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
