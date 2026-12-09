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
    check        run the same view checks as check_views.py (all but the icp_idv ones) with a cold and a warm timing
                 each. With --prefix the checks see only that load's tenants (the views are
                 filtered by tenant_id), so earlier data does not distort counts; without it
                 they see everything.
    cleanup-sql  PRINT the statements that remove only that prefix's rows. Never runs them.

Everything this script sends is a SELECT. Loading is load_clickhouse.py.
"""

import base64
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.request

from check_views import CHECKS

PREFIX = "tenant_00"          # default: the tenants of generate_data.py's default prefix
DB = os.environ.get("CH_DATABASE", "patient_secure")
BRONZE = [("patient_audit_events", "metadata_tenantId"), ("activity_events", "metadata_tenantId"),
          ("data_import_events", "metadata_tenantId"), ("face_biometric_events", "metadata_tenantId"),
          ("configuration_audit_events", "metadata_tenantId"), ("photo_events", "metadata_tenantId"),
          ("hl7_outbound_events", "metadata_tenantId"), ("locations", "tenant_id")]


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


def preflight():
    print(f"Server: {query('SELECT version()')}  user: {query('SELECT currentUser()')}  database: {DB}")
    objs = query(f"SELECT engine, count() FROM system.tables WHERE database = '{DB}' GROUP BY engine ORDER BY engine")
    print("Objects visible to this user (engine, count):")
    print("  " + objs.replace("\n", "\n  ") if objs else "  none: the migrations may not be applied, or the user cannot see them")
    print()
    print(f"  {'table':<30}{'generated':>14}{'other':>14}")
    for table, col in BRONZE:
        try:
            g, o = query(f"SELECT countIf(startsWith({col}, '{PREFIX}')), countIf(NOT startsWith({col}, '{PREFIX}')) "
                         f"FROM {DB}.{table}").split("\t")
            print(f"  {table:<30}{int(g):>14,}{int(o):>14,}")
        except RuntimeError as e:
            print(f"  {table:<30}  ERROR {e}")
    print(f"\n'generated' = tenant ids starting '{PREFIX}'. 'other' rows are never touched by cleanup-sql.")


def scoped(sql: str) -> str:
    """Restrict every patient_secure view in a check to this load's tenants. Each view has a
    tenant_id column, and tenant_id is in each one's dedup key, so filtering first is exact."""
    if PREFIX == "tenant_00" and not _PREFIX_GIVEN:
        return sql
    return re.sub(r"patient_secure\.(\w+)",
                  lambda m: f"(SELECT * FROM patient_secure.{m.group(1)} WHERE startsWith(tenant_id, '{PREFIX}'))", sql)


def check():
    print(f"Server: {query('SELECT version()')}  tenants: "
          f"{PREFIX + '*' if _PREFIX_GIVEN else 'all'}\n")
    failed = False
    width = max(len(c[0]) for c in CHECKS)
    print(f"  {'':5}  {'check':<{width}}  {'value':>12}  {'cold':>7}  {'warm':>7}")
    for name, sql, minimum in CHECKS:
        try:
            q = scoped(sql)
            t0 = time.monotonic(); out = query(q); cold = time.monotonic() - t0
            t0 = time.monotonic(); query(q); warm = time.monotonic() - t0
            value = int(float(out or 0))
        except (RuntimeError, ValueError) as e:
            print(f"  ERROR  {name:<{width}}  {e}")
            failed = True
            continue
        ok = value == 0 if minimum == 0 else value >= minimum
        failed |= not ok
        print(f"  {'ok' if ok else 'FAIL':<5}  {name:<{width}}  {value:>12,}  {cold:>6.1f}s  {warm:>6.1f}s")
    print("\nFAILED" if failed else "\nAll checks passed")
    sys.exit(1 if failed else 0)


def cleanup_sql():
    print(f"-- Removes only rows whose tenant id starts '{PREFIX}' from {DB}. Review, then run as a user")
    print("-- with ALTER DELETE. Mutations run in the background; check system.mutations.")
    for table, col in BRONZE:
        print(f"ALTER TABLE {DB}.{table} DELETE WHERE startsWith({col}, '{PREFIX}');")


_PREFIX_GIVEN = False

if __name__ == "__main__":
    cmds = {"preflight": preflight, "check": check, "cleanup-sql": cleanup_sql}
    argv = sys.argv[1:]
    if "--prefix" in argv:
        i = argv.index("--prefix")
        if i + 1 >= len(argv) or not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", argv[i + 1]):
            sys.exit("ERROR: --prefix needs 1-20 of [A-Za-z0-9_-]")
        PREFIX, _PREFIX_GIVEN = argv[i + 1], True
        argv = argv[:i] + argv[i + 2:]
    if len(argv) != 1 or argv[0] not in cmds:
        sys.exit(__doc__)
    cmds[argv[0]]()
