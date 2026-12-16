#!/usr/bin/env python3
"""
A throwaway local ClickHouse server in a container, with the real migrations applied.

Used to learn the Bronze column types (dump_bronze_schema.py) and to check conversions end to end
(test_convert_snowflake_extract.py, and by hand for a trial on real extracts). Nothing outside the
local machine is contacted: the server listens on 127.0.0.1 and is removed on exit.

    with LocalClickHouse() as ch:
        ch.apply_migrations(BRONZE_MIGRATIONS)
        ch.query("SELECT count() FROM patient_secure.locations")
        # ch.port is the HTTP port, for load_clickhouse.py --no-secure --host 127.0.0.1

Needs docker (or podman as `docker`) and the image `clickhouse-with-goose` (ClickHouse + goose).
"""

import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_MIGRATIONS = os.path.normpath(os.path.join(
    HERE, "..", "..", "..", "..", "infra", "helm", "ch-schema-manager", "migrations"))
DEFAULT_IMAGE = os.environ.get("CH_IMAGE", "clickhouse-with-goose:ci-test")

# The migrations that create the Bronze tables and patient_secure.locations (00002 and 00020 create
# the users that 00021-00026 grant to).
BRONZE_MIGRATIONS = [2, 20, 21, 22, 23, 24, 25, 26, 27, 28, 31, 32, 35]
# Everything the Silver and Gold views need on top of that; 00036/00037 and 00029-00034 belong to
# other products' tables and are not needed.
VIEW_MIGRATIONS = BRONZE_MIGRATIONS + [38, 39, 40, 41, 42, 43, 44] + list(range(45, 55))

# Databases, the users the migrations grant to, and a stand-in for the IDV pipeline's table, which
# 00051 and 00053 read (the real one comes from the IDV migrations, which are not applied here).
BOOTSTRAP_SQL = """
CREATE DATABASE IF NOT EXISTS data_layer_utils;
CREATE DATABASE IF NOT EXISTS patient_secure;
CREATE DATABASE IF NOT EXISTS icp_idv;
CREATE USER IF NOT EXISTS confluent_manager IDENTIFIED WITH sha256_password BY 'localtest' SETTINGS PROFILE 'default';
GRANT CREATE TABLE, DROP TABLE, ALTER TABLE, CREATE VIEW, DROP VIEW, SELECT, INSERT, UPDATE, DELETE
    ON patient_secure.* TO confluent_manager WITH GRANT OPTION;
GRANT CREATE TABLE, SELECT, INSERT ON data_layer_utils.* TO confluent_manager WITH GRANT OPTION;
GRANT CREATE USER, DROP USER, ALTER USER ON *.* TO confluent_manager;
GRANT SYSTEM VIEWS ON patient_secure.* TO confluent_manager;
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
GRANT SELECT ON icp_idv.* TO confluent_manager WITH GRANT OPTION;
CREATE USER IF NOT EXISTS confluent_sink IDENTIFIED WITH sha256_password BY 'localtest' SETTINGS PROFILE 'default';
"""

_PASSWORD_PLACEHOLDERS = re.compile(r"\$\{(PS_ANALYTICS_PASSWORD|CONFLUENT_SINK_PASSWORD|ANALYTICS_PASSWORD)\}")


class ContainerError(RuntimeError):
    pass


def _run(cmd, input=None, timeout=600):
    """Run a command; returns stdout and stderr together (goose logs to stderr)."""
    result = subprocess.run(cmd, input=input, capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise ContainerError(f"{' '.join(cmd[:4])} ... failed ({result.returncode}):\n"
                             f"{(result.stderr + result.stdout).strip()[-2000:]}")
    return result.stdout + result.stderr


def container_runtime_available() -> bool:
    return shutil.which("docker") is not None and subprocess.run(
        ["docker", "image", "inspect", DEFAULT_IMAGE], capture_output=True).returncode == 0


class LocalClickHouse:
    def __init__(self, image=DEFAULT_IMAGE, migrations_dir=DEFAULT_MIGRATIONS):
        self.image = image
        self.migrations_dir = migrations_dir
        self.name = f"ipa-local-ch-{os.getpid()}-{int(time.time())}"
        self.port = None

    def __enter__(self):
        try:
            self._start()
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *exc):
        self.stop()

    def _start(self):
        # The HTTP port is published on the loopback interface only, on a port Docker picks.
        _run(["docker", "run", "-d", "--name", self.name, "--platform", "linux/amd64",
              "-p", "127.0.0.1::8123", "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
              self.image, "/entrypoint.sh"])
        mapping = subprocess.run(["docker", "port", self.name, "8123/tcp"], capture_output=True, text=True,
                                 check=True).stdout.strip().splitlines()[0]
        self.port = int(mapping.rsplit(":", 1)[1])
        for _ in range(60):
            try:
                if self.query("SELECT 1").strip() == "1":
                    break
            except (ContainerError, urllib.error.URLError, ConnectionError):
                pass
            time.sleep(2)
        else:
            raise ContainerError(f"ClickHouse in {self.name} did not answer within 120 seconds")
        self.exec_sql(BOOTSTRAP_SQL)

    def stop(self):
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)

    def query(self, sql: str, params=None) -> str:
        """Run one statement over HTTP as the default user; returns the response body (TSV)."""
        url = f"http://127.0.0.1:{self.port}/"
        if params:
            url += "?" + "&".join(f"{k}={v}" for k, v in params.items())
        req = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=600) as resp:
                return resp.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            raise ContainerError(f"HTTP {e.code}: {e.read().decode('utf-8', 'replace')[:800]}") from None

    def exec_sql(self, sql: str) -> None:
        """Run several statements as the default user (DDL, users and grants)."""
        _run(["docker", "exec", "-i", self.name, "clickhouse-client", "--user", "default",
              "--multiquery"], input=sql)

    def apply_migrations(self, numbers):
        """Apply the Up section of the numbered migrations with goose, as the deployment does,
        with test passwords in place of the secrets the migrations expect."""
        wanted = set(numbers)
        staging = tempfile.mkdtemp(prefix="ipa-migrations-")
        try:
            found = set()
            for name in sorted(os.listdir(self.migrations_dir)):
                m = re.match(r"^(\d{5})_.*\.sql$", name)
                if m and int(m.group(1)) in wanted:
                    with open(os.path.join(self.migrations_dir, name), encoding="utf-8") as f:
                        text = _PASSWORD_PLACEHOLDERS.sub("localtest", f.read())
                    with open(os.path.join(staging, name), "w", encoding="utf-8") as f:
                        f.write(text)
                    found.add(int(m.group(1)))
            if found != wanted:
                raise ContainerError(f"migrations {sorted(wanted - found)} not found in {self.migrations_dir}")
            _run(["docker", "exec", self.name, "mkdir", "-p", "/tmp/migrations"])
            _run(["docker", "cp", staging + "/.", f"{self.name}:/tmp/migrations/"])
        finally:
            shutil.rmtree(staging, ignore_errors=True)
        dsn = ("clickhouse://default@localhost:9000/patient_secure"
               "?dial_timeout=30s&max_execution_time=120")
        out = _run(["docker", "exec", self.name, "goose", "-dir", "/tmp/migrations", "-table",
                    "data_layer_utils.goose_db_version", "clickhouse", dsn, "up"])
        if "successfully migrated" not in out and "no migrations to run" not in out:
            raise ContainerError(f"goose up did not report success:\n{out[-1500:]}")
