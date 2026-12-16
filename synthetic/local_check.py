#!/usr/bin/env python3
"""
Check that generate_data.py output populates the patient_secure silver and gold views.

Applies the real ch-schema-manager migrations (Up sections only) to a throwaway
`clickhouse local` database, loads generated INSERT SQL into the Bronze tables, and
asserts that every gold view returns the rows its arms and branches should produce.
Nothing is sent to a server; the working database is deleted afterwards.

Usage:
    python local_check.py                         # 20k rows per table, clickhouse binary at the repository root
    python local_check.py --rows 100000 --keep    # bigger run, keep the database for poking
    python local_check.py --migrations <dir> --clickhouse <path>

Not applied: 00020, 00036, 00037 and 00044 (another product's table, users, roles, grants), 00026 (grant), 00029, 00030, 00033, 00034
(other products). 00052 and 00054 read icp_idv, so a stub of that table is created and filled with
generated rows. Exit status is 1 if any check fails or any step errors.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

from table_generators import TABLES
from view_checks import CHECKS, IDV_CHECKS

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
DEFAULT_MIGRATIONS = os.path.normpath(os.path.join(
    HERE, "..", "..", "..", "..", "infra", "helm", "ch-schema-manager", "migrations"))

# Bronze and Silver/Gold migrations that depend only on patient_secure and icp_idv (00029 and 00033
# alter other products' tables). 00036 and 00037 are another product's table, and 00044 drops a
# user, so they are not applied.
APPLY = [21, 22, 23, 24, 25, 27, 28, 31, 32, 35] + list(range(38, 44)) + list(range(45, 55))

# Stand-in for the IDV pipeline's table, which 00052 reads; same columns and engine as the one
# tools/test-ps-migrations-local.sh stubs.
ICP_IDV_STUB = """
CREATE DATABASE IF NOT EXISTS icp_idv;
CREATE TABLE IF NOT EXISTS icp_idv.idv_proofing_events_silver_mv
(
    event_type          String,
    metadata_tenantId   String,
    metadata_eventName  String,
    metadata_actionType String,
    inquiry_id          String,
    template_type       String,
    env                 String,
    completed_at_ts     Nullable(DateTime64(3)),
    occurred_at         DateTime64(3),
    verification_count  UInt32
) ENGINE = ReplacingMergeTree ORDER BY (metadata_tenantId, occurred_at, inquiry_id);
"""

# 26.11 returns wrong activity_extract counts with filter push-down on (see the design
# overview, section 7); the views are correct with it off.
CH_SETTINGS = ["--query_plan_filter_push_down=0", "--max_memory_usage=0"]

def clickhouse_local(binary, db_path, args, stdin=None):
    """Run `clickhouse local` on the scratch database and return its stdout. stdin is a string,
    or an open file that is streamed (the INSERT files can be several GB)."""
    cmd = [binary, "local", "--path", db_path] + CH_SETTINGS + args
    if stdin is not None and not isinstance(stdin, str):
        result = subprocess.run(cmd, stdin=stdin, capture_output=True, text=True)
    else:
        result = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"clickhouse local failed ({' '.join(args[:2])}):\n{result.stderr.strip()[-2000:]}")
    return result.stdout


def up_section(path):
    """The SQL between '-- +goose Up' and '-- +goose Down' in a migration file."""
    text = open(path, encoding="utf-8").read()
    up = text.split("-- +goose Up", 1)[1].split("-- +goose Down", 1)[0]
    return "\n".join(line for line in up.splitlines() if not line.lstrip().startswith("-- +goose"))


def apply_migrations(binary, db_path, migrations_dir):
    files = {}
    for name in sorted(os.listdir(migrations_dir)):
        m = re.match(r"^(\d{5})_", name)
        if m and int(m.group(1)) in APPLY:
            files[int(m.group(1))] = os.path.join(migrations_dir, name)
    missing = [n for n in APPLY if n not in files]
    if missing:
        sys.exit(f"ERROR: migrations not found in {migrations_dir}: {missing}")

    print(f"Applying {len(files)} migrations to a scratch database...")
    # The roles are the targets of the Bronze tables' GRANTs.
    setup_sql = ("CREATE DATABASE IF NOT EXISTS patient_secure;\n"
                 "CREATE ROLE IF NOT EXISTS confluent_sink, ps_analytics_read;\n"
                 + ICP_IDV_STUB)
    clickhouse_local(binary, db_path, ["--multiquery"], stdin=setup_sql)
    for n in sorted(files):
        try:
            clickhouse_local(binary, db_path, ["--multiquery"], stdin=up_section(files[n]))
        except RuntimeError as e:
            sys.exit(f"ERROR: migration {os.path.basename(files[n])} did not apply:\n{e}")


def generate_sql(args, sql_dir):
    print(f"Generating {args.rows:,} rows per table (seed {args.seed})...")
    result = subprocess.run(
        [sys.executable, os.path.join(HERE, "generate_data.py"),
         "--rows", str(args.rows), "--seed", str(args.seed),
         "--tenant-prefix", args.tenant_prefix, "--output-dir", sql_dir,
         *(["--profile", args.profile] if args.profile else []),
         "--tables", *TABLES],
        capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"ERROR: generate_data.py failed:\n{result.stdout[-1000:]}\n{result.stderr[-1000:]}")


def load_bronze_tables(binary, db_path, sql_dir):
    print("Loading Bronze tables...")
    for name in sorted(os.listdir(sql_dir)):
        if name.endswith(".sql"):
            path = os.path.join(sql_dir, name)
            started_at = time.monotonic()
            with open(path) as f:
                clickhouse_local(binary, db_path, ["--multiquery"], stdin=f)
            size_mb = os.path.getsize(path) / 1_048_576
            print(f"  {name:<36} {size_mb:>8.0f} MB  {time.monotonic() - started_at:>6.1f}s", flush=True)


def run_checks(binary, db_path):
    """Run every check and print one line each. Returns True if any failed."""
    print()
    width = max(len(c.name) for c in CHECKS + IDV_CHECKS)
    failed = False
    for check in CHECKS + IDV_CHECKS:
        started_at = time.monotonic()
        try:
            out = clickhouse_local(binary, db_path, ["--query", check.sql]).strip()
            value = int(float(out or 0))
        except (RuntimeError, ValueError) as e:
            print(f"  ERROR  {check.name:<{width}}  {e}")
            failed = True
            continue
        ok = check.passes(value)
        failed |= not ok
        print(f"  {'ok   ' if ok else 'FAIL '}  {check.name:<{width}}  {value:>12,}  "
              f"{time.monotonic() - started_at:>7.1f}s")
    print()
    print("FAILED" if failed else "All checks passed")
    return failed


def main():
    ap = argparse.ArgumentParser(description="Check generated data against the patient_secure views")
    ap.add_argument("--rows", type=int, default=20_000, help="rows per Bronze table (default 20000)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--tenant-prefix", default="tenant_", help="passed to generate_data.py")
    ap.add_argument("--profile", default=None, help="passed to generate_data.py (data shaped after the real data)")
    ap.add_argument("--migrations", default=DEFAULT_MIGRATIONS)
    ap.add_argument("--clickhouse", default=os.path.join(REPO_ROOT, "clickhouse"))
    ap.add_argument("--keep", action="store_true", help="keep the working directory and print its path")
    args = ap.parse_args()

    if not os.path.isfile(args.clickhouse) or not os.access(args.clickhouse, os.X_OK):
        sys.exit(f"ERROR: clickhouse binary not found or not executable: {args.clickhouse} "
                 "(by default it is looked for at the repository root; pass --clickhouse <path> to use another)")
    if not os.path.isdir(args.migrations):
        sys.exit(f"ERROR: migrations directory not found: {args.migrations}")

    work = tempfile.mkdtemp(prefix="ipa-check-views-")
    db_path, sql_dir = os.path.join(work, "db"), os.path.join(work, "sql")
    os.makedirs(db_path)
    failed = False
    try:
        apply_migrations(args.clickhouse, db_path, args.migrations)
        generate_sql(args, sql_dir)
        load_bronze_tables(args.clickhouse, db_path, sql_dir)
        failed = run_checks(args.clickhouse, db_path)
    finally:
        if args.keep:
            print(f"Working directory kept: {work}")
        else:
            shutil.rmtree(work, ignore_errors=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
