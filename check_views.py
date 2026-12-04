#!/usr/bin/env python3
"""
Check that generate_data.py output populates the patient_secure silver and gold views.

Applies the real ch-schema-manager migrations (Up sections only) to a throwaway
`clickhouse local` database, loads generated INSERT SQL into the Bronze tables, and
asserts that every gold view returns the rows its arms and branches should produce.
Nothing is sent to a server; the working database is deleted afterwards.

Usage:
    python check_views.py                         # 20k rows per table, ./clickhouse binary
    python check_views.py --rows 100000 --keep    # bigger run, keep the database for poking
    python check_views.py --migrations <dir> --clickhouse <path>

Not applied: 00020 and 00042 (users, grants), 00026 (grant), 00029, 00030, 00033, 00034 (other products),
00050 and 00052 (read icp_idv, which this project does not generate). Exit status is 1 if
any check fails or any step errors.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_MIGRATIONS = os.path.normpath(os.path.join(
    HERE, "..", "..", "..", "infra", "helm", "ch-schema-manager", "migrations"))

# Bronze and Silver/Gold migrations that depend only on patient_secure (00029 and 00033 alter other products' tables).
APPLY = [21, 22, 23, 24, 25, 27, 28, 31, 32] + list(range(35, 42)) + \
        [43, 44, 45, 46, 47, 48, 49, 51]

# 26.11 returns wrong activity_extract counts with filter push-down on (see the design
# overview, section 7); the views are correct with it off.
CH_SETTINGS = ["--query_plan_filter_push_down=0", "--max_memory_usage=0"]

# (name, SQL returning one number, minimum). Each pins one branch of a view that the
# generator has to reach; the comment says which migration it protects.
CHECKS = [
    # 00043 activity_extract arms
    ("activity_extract: Enrollment/Success (arm 1)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' AND activity_subtype='Success'", 1),
    ("activity_extract: Enrollment/SuccessWithDuplicateFound (arm 1)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' AND activity_subtype='SuccessWithDuplicateFound'", 1),
    ("activity_extract: Enrollment/DuplicateFound (arm 2)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' AND activity_subtype='DuplicateFound'", 1),
    ("activity_extract: Identification (arm 3)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Identification' AND activity_subtype IN ('Success','MultipleMatchesFound','Failed')", 1),
    ("activity_extract: Identification/MultipleMatches* (arm 4)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_subtype IN ('MultipleMatchesSuccess','MultipleMatchesFailed')", 1),
    ("activity_extract: Verification (arm 5)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Verification'", 1),
    ("activity_extract: EmergencySearch (arm 6)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='EmergencySearch'", 1),
    ("activity_extract: Enrollment/ReEnrollment (arm 7)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_subtype='ReEnrollment'", 1),
    ("activity_extract: ReEnrollment source 'Registrar' (arm 7)",
     "SELECT count() FROM patient_secure.activity_extract WHERE activity_subtype='ReEnrollment' AND source='Registrar'", 1),
    ("activity_extract: empty workflow_id kept (arms 1, 2, 7)",
     "SELECT count() FROM patient_secure.activity_extract WHERE workflow_id=''", 1),
    ("activity_extract: location resolves from locations (00035 join)",
     "SELECT count() FROM patient_secure.activity_extract WHERE location_name IS NOT NULL", 1),
    ("activity_extract: location_id without a locations row is NULL",
     "SELECT count() FROM patient_secure.activity_extract WHERE location_id != '' AND location_name IS NULL", 0),
    # 00039 + 00044
    ("configuration_settings_silver: retention parsed from custom-settings (00039)",
     "SELECT count() FROM patient_secure.configuration_settings_silver WHERE data_retention_period_months IS NOT NULL", 1),
    ("configuration_settings_silver: snapshot without a retention value is NULL",
     "SELECT count() FROM patient_secure.configuration_settings_silver WHERE data_retention_period_months IS NULL", 1),
    ("inactive_patients returns rows (00044)",
     "SELECT count() FROM patient_secure.inactive_patients", 1),
    ("inactive_patients: some patients are still active (not every patient listed)",
     # a join of two one-row subqueries: a scalar subquery over the UNION ALL activity_extract printed
     # its result once per stream (5 to 14 times) on clickhouse local 26.11
     "SELECT a.n - b.n FROM (SELECT uniqExact(tenant_id, patient_id) AS n FROM patient_secure.activity_extract "
     "WHERE patient_id != '') AS a CROSS JOIN (SELECT count() AS n FROM patient_secure.inactive_patients) AS b", 1),
    ("inactive_patients: a tenant with a non-default retention has inactive patients",
     "SELECT uniqExact(ip.tenant_id) FROM patient_secure.inactive_patients ip INNER JOIN "
     "(SELECT tenant_id FROM patient_secure.configuration_settings_silver WHERE data_retention_period_months IS NOT NULL "
     " AND data_retention_period_months != 36) c ON ip.tenant_id = c.tenant_id", 1),
    # 00045 / 00046 / 00047
    ("audit_extract: PatientCreation",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientCreation'", 1),
    ("audit_extract: PatientSearch",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientSearch'", 1),
    ("audit_extract: PatientDeletion",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion'", 1),
    ("audit_extract: PatientUpdate",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientUpdate'", 1),
    ("audit_extract: PhotoUpdate (updated_demographic_type = 'Photo')",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PhotoUpdate'", 1),
    ("audit_extract: deletion takes the original enrollment source (join to creation)",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion' "
     "AND created_by IN ('Data import','Account creation','Account access','Remote enrollment','Kiosk')", 1),
    ("audit_extract: deletion by 'Data retention policy' passes through",
     "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion' AND created_by='Data retention policy'", 1),
    ("patient_update_history returns rows",
     "SELECT count() FROM patient_secure.patient_update_history", 1),
    ("imported_data returns rows",
     "SELECT count() FROM patient_secure.imported_data", 1),
    # 00048
    ("hl7_outbound_summary: failed_count",
     "SELECT sum(failed_count) FROM patient_secure.hl7_outbound_summary", 1),
    ("hl7_outbound_summary: successful_count",
     "SELECT sum(successful_count) FROM patient_secure.hl7_outbound_summary", 1),
    ("hl7_outbound_summary: unsent_count (needs NULL sent timestamp and not processed)",
     "SELECT sum(unsent_count) FROM patient_secure.hl7_outbound_summary", 1),
    # 00049
    ("face_biometric_enrollment_licenses returns rows (enrollments on or after 2025-01-01)",
     "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses", 1),
    ("face_biometric_enrollment_licenses: fully deleted users have deleted_at and license_end_date",
     "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses WHERE deleted_at IS NOT NULL AND license_end_date IS NOT NULL", 1),
    ("face_biometric_enrollment_licenses: users still licensed (no deletion)",
     "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses WHERE deleted_at IS NULL", 1),
    ("face_biometric_enrollment_licenses: a deletion earlier than its enrollment is kept (parity with V1.155)",
     "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses WHERE deleted_at < enrolled_at", 1),
    # 00051
    ("activity_summary returns rows",
     "SELECT count() FROM patient_secure.activity_summary", 1),
]


def _ch(binary, path, args, stdin=None, check=True):
    cmd = [binary, "local", "--path", path] + CH_SETTINGS + args
    # stdin may be a string or an open file (streamed, for multi-GB INSERT files)
    if stdin is not None and not isinstance(stdin, str):
        r = subprocess.run(cmd, stdin=stdin, capture_output=True, text=True)
    else:
        r = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"clickhouse local failed ({' '.join(args[:2])}):\n{r.stderr.strip()[-2000:]}")
    return r.stdout


def up_section(path):
    text = open(path, encoding="utf-8").read()
    up = text.split("-- +goose Up", 1)[1].split("-- +goose Down", 1)[0]
    return "\n".join(line for line in up.splitlines() if not line.lstrip().startswith("-- +goose"))


def main():
    ap = argparse.ArgumentParser(description="Check generated data against the patient_secure views")
    ap.add_argument("--rows", type=int, default=20_000, help="rows per Bronze table (default 20000)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--tenant-prefix", default="tenant_", help="passed to generate_data.py")
    ap.add_argument("--migrations", default=DEFAULT_MIGRATIONS)
    ap.add_argument("--clickhouse", default=os.path.join(HERE, "clickhouse"))
    ap.add_argument("--keep", action="store_true", help="keep the working directory and print its path")
    args = ap.parse_args()

    if not os.path.isfile(args.clickhouse) or not os.access(args.clickhouse, os.X_OK):
        sys.exit(f"ERROR: clickhouse binary not found or not executable: {args.clickhouse}")
    if not os.path.isdir(args.migrations):
        sys.exit(f"ERROR: migrations directory not found: {args.migrations}")

    work = tempfile.mkdtemp(prefix="ipa-check-views-")
    db, sql_dir = os.path.join(work, "db"), os.path.join(work, "sql")
    os.makedirs(db)
    failed = False
    try:
        files = {}
        for name in sorted(os.listdir(args.migrations)):
            m = re.match(r"^(\d{5})_", name)
            if m and int(m.group(1)) in APPLY:
                files[int(m.group(1))] = os.path.join(args.migrations, name)
        missing = [n for n in APPLY if n not in files]
        if missing:
            sys.exit(f"ERROR: migrations not found in {args.migrations}: {missing}")

        print(f"Applying {len(files)} migrations to a scratch database...")
        _ch(args.clickhouse, db, ["--multiquery"], stdin="CREATE DATABASE IF NOT EXISTS patient_secure;\n"
                  "CREATE ROLE IF NOT EXISTS confluent_sink, ps_analytics_read;\n")  # targets of the Bronze GRANTs
        for n in sorted(files):
            try:
                _ch(args.clickhouse, db, ["--multiquery"], stdin=up_section(files[n]))
            except RuntimeError as e:
                sys.exit(f"ERROR: migration {os.path.basename(files[n])} did not apply:\n{e}")

        print(f"Generating {args.rows:,} rows per table (seed {args.seed})...")
        gen = subprocess.run(
            [sys.executable, os.path.join(HERE, "generate_data.py"), "--rows", str(args.rows),
             "--seed", str(args.seed), "--tenant-prefix", args.tenant_prefix,
             "--output-dir", sql_dir],
            capture_output=True, text=True)
        if gen.returncode != 0:
            sys.exit(f"ERROR: generate_data.py failed:\n{gen.stdout[-1000:]}\n{gen.stderr[-1000:]}")

        print("Loading Bronze tables...")
        for name in sorted(os.listdir(sql_dir)):
            if name.endswith(".sql"):
                t0 = time.monotonic()
                with open(os.path.join(sql_dir, name)) as f:
                    _ch(args.clickhouse, db, ["--multiquery"], stdin=f)
                print(f"  {name:<36} {os.path.getsize(os.path.join(sql_dir, name)) / 1_048_576:>8.0f} MB  {time.monotonic() - t0:>6.1f}s", flush=True)

        print()
        width = max(len(c[0]) for c in CHECKS)
        for name, sql, minimum in CHECKS:
            t0 = time.monotonic()
            try:
                out = _ch(args.clickhouse, db, ["--query", sql]).strip()
                value = int(float(out or 0))
            except (RuntimeError, ValueError) as e:
                print(f"  ERROR  {name:<{width}}  {e}")
                failed = True
                continue
            # minimum 0 means "must be exactly 0"
            ok = value == 0 if minimum == 0 else value >= minimum
            failed |= not ok
            print(f"  {'ok   ' if ok else 'FAIL '}  {name:<{width}}  {value:>12,}  {time.monotonic() - t0:>7.1f}s")
        print()
        print("FAILED" if failed else "All checks passed")
    finally:
        if args.keep:
            print(f"Working directory kept: {work}")
        else:
            shutil.rmtree(work, ignore_errors=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
