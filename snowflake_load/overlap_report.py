#!/usr/bin/env python3
"""
Read-only report: how many Snowflake extract rows would `--overlap skip` leave out wrongly?

load_snowflake_extract.py cuts each Bronze table at ONE time: min(metadata_occurredAt) of the whole table, and
imports only extract rows strictly older. A table fed by several variants (metadata_actionType) loses rows of a
variant whose live data started later than the table's first event. This script counts them, per variant:

    <table cut    rows skip mode would import (older than the table-wide first event)
    <variant cut  rows older than that variant's own first event in ClickHouse (what a per-variant cut imports)
    GAP           the difference: rows skip mode would drop although ClickHouse has no such variant row yet

ClickHouse side, one of:
    live   CH_HOST, CH_USER, CH_PASSWORD_FILE (or CH_PASSWORD) in the environment; runs SELECT only (HTTPS, 8443)
    csv    --ch-csv-dir DIR holding <table>_*.csv from the console query
           SELECT metadata_actionType, metadata_eventName, count(), toDateTime(min(metadata_occurredAt)/1000) AS first_event
           ... GROUP BY 1, 2   (second precision, so rows inside the cut's own second are approximate)

Prints names, counts and timestamps only, never a row value. The extracts are real patient data.

    python3 overlap_report.py --input-dir <extracts> [--ch-csv-dir /tmp] [--include <source> ...]
    python3 overlap_report.py --input-dir <extracts> --export-first-events <dir>   # live, also saves the CSVs
    python3 overlap_report.py --self-test
"""

import argparse
import base64
import csv
import datetime as dt
import json
import os
import re
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

csv.field_size_limit(sys.maxsize)
DB = "patient_secure"
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
DEFAULT_MAPPING = Path(__file__).resolve().parent / "snowflake_extract_mapping.json"


class ReportError(Exception):
    """A refusal or failure; the message names what failed and never holds a row value."""


def to_ms(text, where):
    try:
        d = dt.datetime.fromisoformat(text.strip().replace(" ", "T"))
    except ValueError:
        raise ReportError(
            f"{where}: not an ISO timestamp (length {len(text)})"
        ) from None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return (d - EPOCH) // dt.timedelta(milliseconds=1)


def fmt(ms):
    if ms is None:
        return "-"
    return (EPOCH + dt.timedelta(milliseconds=ms)).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def read_password():
    pw_file = os.environ.get("CH_PASSWORD_FILE")
    if pw_file:
        return Path(pw_file).read_text(encoding="utf-8").strip()
    return os.environ.get("CH_PASSWORD", "")


def ch_query(sql, label):
    """Run one SELECT over HTTPS as CH_USER; the answer's text. Errors name `label`, never the password."""
    host, user, port = (
        os.environ.get("CH_HOST", ""),
        os.environ.get("CH_USER", ""),
        os.environ.get("CH_PORT", "8443"),
    )
    if (
        not re.fullmatch(r"[A-Za-z0-9.-]+", host)
        or not re.fullmatch(r"\w+", user)
        or not port.isdigit()
    ):
        raise ReportError(
            "set CH_HOST and CH_USER (optionally CH_PORT) in the environment; plain names only"
        )
    pw = read_password()
    if not pw:
        raise ReportError("set CH_PASSWORD_FILE (preferred) or CH_PASSWORD")
    auth = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
    req = urllib.request.Request(
        f"https://{host}:{port}/", data=sql.encode(), headers={"Authorization": auth}
    )
    try:
        return urllib.request.urlopen(req, timeout=300).read().decode()
    except urllib.error.HTTPError as e:
        raise ReportError(
            f"{label}: ClickHouse answered {e.code}: {e.read().decode()[:200]}"
        ) from None
    except OSError as e:
        raise ReportError(
            f"{label}: connection to {host}:{port} failed: {e} (IP allowlist? VPN?)"
        ) from None


def ch_live(tables):
    out = {}
    for t in tables:
        sql = f"SELECT metadata_actionType, count(), min(metadata_occurredAt) FROM {DB}.{t} GROUP BY 1 FORMAT TSV"
        text = ch_query(sql, f"{DB}.{t}")
        out[t] = {
            a: (int(n), int(m))
            for a, n, m in (line.split("\t") for line in text.splitlines())
        }
    return out


def export_first_events(tables, directory):
    """Write <table>_<UTC date>.csv per table, in the shape ch_csv reads (the console query's shape)."""
    Path(directory).mkdir(parents=True, exist_ok=True)
    for t in tables:
        sql = (
            "SELECT metadata_actionType, metadata_eventName, count(), "
            "toDateTime(min(metadata_occurredAt) / 1000, 'UTC') AS first_event "
            f"FROM {DB}.{t} GROUP BY 1, 2 ORDER BY first_event FORMAT CSVWithNames"
        )
        text = ch_query(sql, f"{DB}.{t}")
        path = Path(directory) / f"{t}_{dt.datetime.now(dt.timezone.utc).date()}.csv"
        path.write_text(text, encoding="utf-8")
        print(f"wrote {path} ({len(text.splitlines()) - 1} variants)")


def ch_csv(tables, directory):
    out = {}
    for t in tables:
        files = sorted(Path(directory).glob(f"{t}_*.csv"))
        if not files:
            raise ReportError(f"no {t}_*.csv in {directory}")
        with files[-1].open(newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        out[t] = {}
        for (
            r
        ) in rows:  # grouped by (actionType, eventName): fold the event names together
            n, ms = int(r["count()"]), to_ms(r["first_event"], files[-1].name)
            old_n, old_ms = out[t].get(r["metadata_actionType"], (0, ms))
            out[t][r["metadata_actionType"]] = (old_n + n, min(old_ms, ms))
    return out


def ch_daily(tables):
    """{table: {variant: {UTC date: rows}}} from ClickHouse, by the event time (metadata_occurredAt)."""
    out = {}
    for t in tables:
        sql = (
            "SELECT metadata_actionType, "
            "toDate(toDateTime(intDiv(metadata_occurredAt, 1000), 'UTC')) AS d, count() "
            f"FROM {DB}.{t} GROUP BY 1, 2 FORMAT TSV"
        )
        out[t] = {}
        for line in ch_query(sql, f"{DB}.{t} daily").splitlines():
            action, day, n = line.split("\t")
            out[t].setdefault(action, {})[dt.date.fromisoformat(day)] = int(n)
    return out


def weekly_gaps(extract_days, ch_days):
    """(gaps, days compared, days that differ). gaps: {week start (Monday): extract rows - ClickHouse rows}.
    Only days strictly after the variant's first ClickHouse day and before the extract's last day are compared:
    those two days are partial by construction."""
    if not extract_days or not ch_days:
        return {}, 0, 0
    first, last = min(ch_days), max(extract_days)
    gaps, compared, differing = {}, 0, 0
    for day in sorted(extract_days.keys() | ch_days.keys()):
        if first < day < last:
            diff = extract_days.get(day, 0) - ch_days.get(day, 0)
            week = day - dt.timedelta(days=day.weekday())
            gaps[week] = gaps.get(week, 0) + diff
            compared += 1
            differing += diff != 0
    return gaps, compared, differing


def print_weekly(rows):
    """rows: [(table, variant, gaps, compared, differing)]. Positive = rows the extract has and ClickHouse lacks."""
    all_weeks = {w for _, _, gaps, _, _ in rows for w in gaps}
    # Only weeks where some variant differs: after a full load there are about 150 weeks, nearly all zero.
    weeks = sorted(
        w for w in all_weeks if any(gaps.get(w, 0) for _, _, gaps, _, _ in rows)
    )
    print(
        f"\nextract rows minus ClickHouse rows, per week (Monday); positive = ClickHouse has fewer. "
        f"{len(all_weeks)} weeks compared, {len(weeks)} with a difference (only those are shown)."
    )
    print(
        f"{'table':<27}{'variant':<27}"
        + "".join(f"{w:%m-%d}".rjust(9) for w in weeks)
        + f"{'days off':>12}"
    )
    for table, variant, gaps, compared, differing in rows:
        cells = "".join(f"{gaps.get(w, 0):,}".rjust(9) for w in weeks)
        print(f"{table:<27}{variant:<27}{cells}{f'{differing}/{compared}':>12}")


def scan(path, variant, table_cut, variant_cut, daily=None):
    """One pass over an extract: rows of the variant, other-variant rows, min/max time, rows below each cut.
    `daily`, when given, is filled with {days since the epoch: rows} for the variant's rows."""
    kept = other = below_table = below_variant = 0
    lo = hi = None
    with Path(path).open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            raise ReportError(f"{path} is empty")
        for col in ("ACTION_TYPE", "OCCURRED_AT"):
            if col not in header:
                raise ReportError(f"{path}: column {col} missing from the header")
        ai, oi = header.index("ACTION_TYPE"), header.index("OCCURRED_AT")
        for n, row in enumerate(reader, 2):
            if row[ai] == variant:
                ms = to_ms(row[oi], f"{Path(path).name} row {n}")
                kept += 1
                if daily is not None:
                    day = ms // 86_400_000
                    daily[day] = daily.get(day, 0) + 1
                if lo is None or ms < lo:
                    lo = ms
                if hi is None or ms > hi:
                    hi = ms
                below_table += table_cut is None or ms < table_cut
                below_variant += variant_cut is None or ms < variant_cut
            else:
                other += 1
    return kept, other, lo, hi, below_table, below_variant


def report(args):
    all_entries = json.loads(Path(args.mapping).read_text(encoding="utf-8"))["entries"]
    unknown = set(args.include) - {e["source"] for e in all_entries}
    if unknown:
        raise ReportError(f"unknown --include source(s): {sorted(unknown)}")
    entries = [
        e for e in all_entries if e.get("default") or e["source"] in args.include
    ]
    if args.tables:
        unknown = set(args.tables) - {e["bronze_table"] for e in entries}
        if unknown:
            raise ReportError(f"unknown --tables name(s): {sorted(unknown)}")
        entries = [e for e in entries if e["bronze_table"] in args.tables]
    tables = sorted({e["bronze_table"] for e in entries})
    for t in tables:
        if not re.fullmatch(r"[a-z_0-9]+", t):
            raise ReportError(f"unexpected table name in the mapping: {t!r}")
    if args.export_first_events:
        export_first_events(tables, args.export_first_events)
    if args.daily and args.ch_csv_dir:
        raise ReportError(
            "--daily needs a live ClickHouse connection; leave out --ch-csv-dir"
        )
    if args.ch_csv_dir:
        ch = ch_csv(tables, args.ch_csv_dir)
    else:
        ch = ch_live(tables)
    ch_by_day = {}
    if args.daily:
        ch_by_day = ch_daily(tables)
    weekly = []

    print(
        f"{'table':<27}{'variant':<27}{'file rows':>12}{'other':>8} {'extract first':<24}{'extract last':<24}"
        f"{'CH rows':>10} {'CH first':<24}{'<table cut':>12}{'<variant cut':>13}{'GAP':>10}"
    )
    missing = []
    for e in entries:
        path = Path(args.input_dir) / (e["source"] + ".csv")
        if path.exists():
            per_variant = ch[e["bronze_table"]]
            table_cut = min((m for _, m in per_variant.values()), default=None)
            n_ch, v_cut = per_variant.get(e["variant"], (0, None))
            daily = None
            if args.daily:
                daily = {}
            kept, other, lo, hi, bt, bv = scan(
                path, e["variant"], table_cut, v_cut, daily
            )
            if args.daily:
                extract_days = {
                    EPOCH.date() + dt.timedelta(days=k): n for k, n in daily.items()
                }
                ch_days = ch_by_day[e["bronze_table"]].get(e["variant"], {})
                weekly.append(
                    (
                        e["bronze_table"],
                        e["variant"],
                        *weekly_gaps(extract_days, ch_days),
                    )
                )
            print(
                f"{e['bronze_table']:<27}{e['variant']:<27}{kept:>12,}{other:>8,} {fmt(lo):<24}{fmt(hi):<24}"
                f"{n_ch:>10,} {fmt(v_cut):<24}{bt:>12,}{bv:>13,}{bv - bt:>10,}",
                flush=True,
            )
        else:
            missing.append(e["source"])
    if weekly:
        print_weekly(weekly)
    if missing:
        raise ReportError(f"extract file(s) not found in {args.input_dir}: {missing}")


def self_test():
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "x.csv"
        with path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["ACTION_TYPE", "OCCURRED_AT"])
            w.writerows(
                [
                    ["PatientCreation", "2026-10-26 13:00:00"],
                    ["PatientCreation", "2026-10-26 13:37:17"],
                    ["PatientRead", "2026-10-26 13:00:00"],
                ]
            )
        # table cut 13:37:17 (another variant started then); this variant's first live event is 14:00:00
        r = scan(
            path,
            "PatientCreation",
            to_ms("2026-10-26 13:37:17", "t"),
            to_ms("2026-10-26 14:00:00", "t"),
        )
        assert r[:2] == (2, 1) and r[4:] == (1, 2), (
            r
        )  # 1 below the table cut, 2 below the variant cut: gap 1
        (Path(d) / "patient_audit_events_2026-12-19.csv").write_text(
            '"metadata_actionType","metadata_eventName",count(),first_event\n'
            '"PatientRead","PatientAudit",5,2026-10-26 13:37:17\n'
            '"PatientRead","Other",2,2026-10-26 13:30:00\n',
            encoding="utf-8-sig",
        )
        d1, d2, d3, d4 = (dt.date(2026, 11, n) for n in (1, 2, 3, 4))
        # day 1 is the variant's first ClickHouse day and day 4 the extract's last: both excluded
        gaps, compared, differing = weekly_gaps(
            {d1: 9, d2: 10, d3: 7, d4: 5}, {d1: 3, d2: 10, d3: 4}
        )
        # 2026-11-02 is a Monday: days 2 and 3 both land in that week (0 + 3 rows)
        assert gaps == {dt.date(2026, 11, 2): 3}, gaps
        assert (compared, differing) == (2, 1), (compared, differing)
        got = ch_csv(["patient_audit_events"], d)
        assert got == {
            "patient_audit_events": {
                "PatientRead": (7, to_ms("2026-10-26 13:30:00", "t"))
            }
        }, got
    print("self-test ok")


def main(argv=None):
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--input-dir")
    p.add_argument("--mapping", default=str(DEFAULT_MAPPING))
    p.add_argument(
        "--ch-csv-dir", help="read ClickHouse first-event CSVs instead of connecting"
    )
    p.add_argument(
        "--include",
        nargs="*",
        default=[],
        help="extra sources (file stems) that are off by default",
    )
    p.add_argument(
        "--tables",
        nargs="*",
        default=[],
        help="only these Bronze tables (default: all that the sources feed)",
    )
    p.add_argument(
        "--export-first-events",
        metavar="DIR",
        help="live mode: also save each table's per-variant first-event CSV in DIR (read back by --ch-csv-dir)",
    )
    p.add_argument(
        "--daily",
        action="store_true",
        help="live mode: also compare extract and ClickHouse row counts per day, summed per week",
    )
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args(argv)
    if not args.self_test and not args.input_dir:
        p.error("--input-dir is required")
    try:
        if args.self_test:
            self_test()
        else:
            report(args)
    except ReportError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
