#!/usr/bin/env python3
"""
Read-only preflight, view timing and cleanup SQL for a ClickHouse Cloud sandbox that holds
(or will hold) generated IPA data in patient_secure.

Connection comes from the environment, never from the command line:
    CH_HOST=<service host>  CH_USER=<user>  CH_PASSWORD_FILE=<file holding the password>
    (CH_PASSWORD also works; CH_PORT defaults to 8443, CH_DATABASE to patient_secure)

Subcommands (all take --prefix P, the tenant prefix of one generate_data.py load; default
tenant_00, the old default tenants):
    preflight    version, which objects exist, and per Bronze table how many rows carry the
                 prefix versus anything else. Run it BEFORE loading.
    check        run the same view checks as local_check.py (all but the icp_idv ones) with a cold and a warm timing
                 each. With --prefix the checks see only that load's tenants (the views are
                 filtered by tenant_id), so earlier data does not distort counts; without it
                 they see everything.
    cleanup-sql  PRINT the statements that remove only that prefix's rows. Never runs them.

Everything this script sends is a SELECT. Loading is load_clickhouse.py.
"""

import base64
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.request

from view_checks import CHECKS

# The tenants of generate_data.py's default prefix. preflight and cleanup-sql use it when
# --prefix is not given; check then leaves its queries unscoped.
DEFAULT_PREFIX = "tenant_00"
DB = os.environ.get("CH_DATABASE", "patient_secure")

# (Bronze table, its tenant column)
BRONZE = [(table, "metadata_tenantId") for table in (
    "patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
    "configuration_audit_events", "photo_events", "hl7_outbound_events")]
BRONZE.append(("locations", "tenant_id"))


def _password() -> str:
    path = os.environ.get("CH_PASSWORD_FILE")
    if path:
        with open(path, encoding="utf-8") as f:
            return f.readline().rstrip("\r\n")
    return os.environ.get("CH_PASSWORD", "")


def _conn():
    host = os.environ.get("CH_HOST")
    user = os.environ.get("CH_USER")
    if not host or not user:
        sys.exit("ERROR: set CH_HOST and CH_USER (and CH_PASSWORD_FILE or CH_PASSWORD)")
    port = os.environ.get("CH_PORT", "8443")
    creds = base64.b64encode(f"{user}:{_password()}".encode()).decode()
    return f"https://{host}:{port}/", creds


def query(sql: str, fmt: str = "TSV") -> str:
    url, creds = _conn()
    req = urllib.request.Request(f"{url}?default_format={fmt}", data=sql.encode(), method="POST")
    req.add_header("Authorization", f"Basic {creds}")
    try:
        with urllib.request.urlopen(req, context=ssl.create_default_context(), timeout=600) as r:
            return r.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code}: {e.read().decode(errors='replace')[:400]}") from e


def preflight(prefix):
    print(f"Server: {query('SELECT version()')}  user: {query('SELECT currentUser()')}  database: {DB}")
    objects = query(f"SELECT engine, count() FROM system.tables WHERE database = '{DB}' "
                    "GROUP BY engine ORDER BY engine")
    print("Objects visible to this user (engine, count):")
    if objects:
        print("  " + objects.replace("\n", "\n  "))
    else:
        print("  none: the migrations may not be applied, or the user cannot see them")
    print()
    print(f"  {'table':<30}{'generated':>14}{'other':>14}")
    for table, col in BRONZE:
        try:
            generated, other = query(
                f"SELECT countIf(startsWith({col}, '{prefix}')), countIf(NOT startsWith({col}, '{prefix}')) "
                f"FROM {DB}.{table}").split("\t")
            print(f"  {table:<30}{int(generated):>14,}{int(other):>14,}")
        except RuntimeError as e:
            print(f"  {table:<30}  ERROR {e}")
    print(f"\n'generated' = tenant ids starting '{prefix}'. 'other' rows are never touched by cleanup-sql.")


def scoped(sql, prefix):
    """Restrict every patient_secure view in a check to the tenants starting with `prefix`
    (None leaves the query as it is). Each view has a tenant_id column, and tenant_id is in each
    one's dedup key, so filtering first is exact."""
    if prefix is None:
        return sql
    def tenant_filtered(match):
        view = match.group(1)
        return f"(SELECT * FROM patient_secure.{view} WHERE startsWith(tenant_id, '{prefix}'))"

    return re.sub(r"patient_secure\.(\w+)", tenant_filtered, sql)


def timed_query(sql):
    started_at = time.monotonic()
    result = query(sql)
    return result, time.monotonic() - started_at


def check(prefix):
    print(f"Server: {query('SELECT version()')}  tenants: {prefix + '*' if prefix else 'all'}\n")
    failed = False
    width = max(len(c.name) for c in CHECKS)
    print(f"  {'':5}  {'check':<{width}}  {'value':>12}  {'cold':>7}  {'warm':>7}")
    for check in CHECKS:
        try:
            sql = scoped(check.sql, prefix)
            out, cold = timed_query(sql)
            _, warm = timed_query(sql)    # the second run is served from the warm cache
            value = int(float(out or 0))
        except (RuntimeError, ValueError) as e:
            print(f"  ERROR  {check.name:<{width}}  {e}")
            failed = True
            continue
        ok = check.passes(value)
        failed |= not ok
        print(f"  {'ok' if ok else 'FAIL':<5}  {check.name:<{width}}  {value:>12,}  "
              f"{cold:>6.1f}s  {warm:>6.1f}s")
    print("\nFAILED" if failed else "\nAll checks passed")
    sys.exit(1 if failed else 0)


def cleanup_sql(prefix):
    print(f"-- Removes only rows whose tenant id starts '{prefix}' from {DB}. Review, then run as a user")
    print("-- with ALTER DELETE. Mutations run in the background; check system.mutations.")
    for table, col in BRONZE:
        print(f"ALTER TABLE {DB}.{table} DELETE WHERE startsWith({col}, '{prefix}');")


COMMANDS = {"preflight": preflight, "check": check, "cleanup-sql": cleanup_sql}


def parse_command_line(argv):
    """Returns (command name, prefix or None). --prefix may come before or after the command."""
    prefix = None
    if "--prefix" in argv:
        i = argv.index("--prefix")
        if i + 1 >= len(argv) or not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", argv[i + 1]):
            sys.exit("ERROR: --prefix needs 1-20 of [A-Za-z0-9_-]")
        prefix = argv[i + 1]
        argv = argv[:i] + argv[i + 2:]
    if len(argv) != 1 or argv[0] not in COMMANDS:
        sys.exit(__doc__)
    return argv[0], prefix


if __name__ == "__main__":
    command, prefix = parse_command_line(sys.argv[1:])
    if command == "check":
        check(prefix)    # without --prefix the checks see every tenant
    else:
        COMMANDS[command](prefix or DEFAULT_PREFIX)
