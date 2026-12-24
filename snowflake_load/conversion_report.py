"""Running the converter and reading its report: the rows and fingerprints it expects for each table."""

import json
import os
import subprocess
import sys
from typing import Optional

# ch_access first: it puts ../common on sys.path, where load_clickhouse lives.
from ch_access import DriverError, HERE, environment_without_secrets

import convert_snowflake_extract as converter
import fingerprint

# The two tables that are not event tables.
LOCATIONS = "locations"            # no event time: never part of a window, never deleted from
IDV_TABLE = "idv_proofing_events_silver_mv"   # lives in another database; converted on request, never loaded here

# Locations first: it is reference data the event tables are read against. Then the event tables, the
# large ones (patient audit, activity) before the small. A converted table not listed here (photo_events,
# with --include) loads last.
LOAD_ORDER = ["locations", "patient_audit_events", "activity_events", "data_import_events",
              "face_biometric_events", "configuration_audit_events", "hl7_outbound_events"]

# The only tables --overlap replace may delete from. The table name in a DELETE comes from here, never from
# the arguments or the files.
EVENT_TABLES = ("patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
                "configuration_audit_events", "hl7_outbound_events")

REPORT_FILE = converter.REPORT_FILE_NAME
CONVERTED_SUFFIX = ".csv.gz"


# ---------------------------------------------------------------------------
# The conversion and its report
# ---------------------------------------------------------------------------

def convert_extract(args, work_dir: str, limit_rows: Optional[int], window: "Window" = None,
                    cuts_path: Optional[str] = None) -> list:
    """Run the converter as a child process into `work_dir` and return its report. The child prints its own
    report and warnings straight to this terminal. Raises DriverError when it fails; nothing was loaded."""
    command = [sys.executable, os.path.join(HERE, "convert_snowflake_extract.py"), "--input-dir", args.input_dir,
               "--output-dir", work_dir, "--jobs", str(args.jobs)]
    if limit_rows:
        command += ["--limit-rows", str(limit_rows)]
    for flag, names in (("--include", args.include), ("--exclude", args.exclude)):
        if names:
            command += [flag, *names]
    if args.all_config:
        command.append("--all-config")
    if window is not None and window.from_text is not None:
        command += ["--from", window.from_text]
    if window is not None and window.until_text is not None:
        command += ["--until", window.until_text]
    if cuts_path:
        command += ["--cuts-file", cuts_path]
    result = subprocess.run(command, env=environment_without_secrets())
    if result.returncode != 0:
        raise DriverError("the conversion failed (see its message above); nothing was loaded")
    return read_report(work_dir)


def read_report(work_dir: str) -> list:
    """The converter's conversion-report.json of `work_dir`: one entry per converted file."""
    path = os.path.join(work_dir, REPORT_FILE)
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as error:
        raise DriverError(f"cannot read {path}: {error}; convert first (leave out --reuse-converted)") from None


def expected_rows(report: list) -> dict:
    """{Bronze table: rows written across its variant files}, leaving out the IDV table, which lives in
    another database and is not loaded by this driver."""
    totals = {}
    for entry in report:
        if entry["table"] == IDV_TABLE:
            continue
        totals[entry["table"]] = totals.get(entry["table"], 0) + entry["rows_written"]
    return totals


def expected_fingerprints(report: list) -> dict:
    """{Bronze table: the fingerprint of the source rows written across its variant files}, read from the
    conversion report. A report made before fingerprints existed is refused rather than loaded unchecked."""
    parts = {}
    for entry in report:
        if entry["table"] == IDV_TABLE:
            continue
        file_name = os.path.basename(entry["path"])
        if not entry.get("fingerprint"):
            raise DriverError(f"{file_name} has no fingerprint in the conversion report; "
                              "convert again (leave out --reuse-converted)")
        try:
            parts.setdefault(entry["table"], []).append(fingerprint.Fingerprint.from_dict(entry["fingerprint"]))
        except (KeyError, ValueError) as error:
            raise DriverError(f"the fingerprint of {file_name} in the conversion report is "
                              f"unreadable ({error}); convert again") from None
    return {table: fingerprint.sum_of(fps) for table, fps in parts.items()}


def _refuse_files_the_conversion_did_not_write(work_dir: str, report: list) -> None:
    """The loader loads every .csv.gz in the directory, so a file left by an earlier run would be loaded as
    well. Refuse a directory that holds one."""
    converted = {os.path.basename(entry["path"]) for entry in report}
    stale = sorted(name for name in os.listdir(work_dir) if name.endswith(CONVERTED_SUFFIX) and name not in converted)
    if stale:
        raise DriverError(f"{work_dir} holds converted files that this conversion did not write ({stale}); "
                          "the loader would load them too. Use an empty --work-dir.")


def read_conversion(report: list, work_dir: str) -> tuple:
    """(rows expected per table, fingerprint expected per table) from the report, after checking that the
    work directory holds nothing the report does not list."""
    expected = expected_rows(report)
    expected_fp = expected_fingerprints(report)
    _refuse_files_the_conversion_did_not_write(work_dir, report)
    return expected, expected_fp


def narrow_to_requested_tables(requested, available) -> list:
    """`available` limited to the tables named by --tables (all of them when it is not given). A name that is
    not among them is an error: it would otherwise be skipped silently."""
    if not requested:
        return list(available)
    unknown = sorted(set(requested) - set(available))
    if unknown:
        raise DriverError(f"--tables names {unknown}, which are not converted; converted: {sorted(available)}. "
                          "Name only converted tables (a table that is off by default needs --include).")
    return [table for table in available if table in requested]


def ordered(tables) -> list:
    """The tables in LOAD_ORDER; any table not listed there comes last, alphabetically."""
    return [t for t in LOAD_ORDER if t in tables] + sorted(t for t in tables if t not in LOAD_ORDER)
