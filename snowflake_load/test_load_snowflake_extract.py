#!/usr/bin/env python3
"""Tests for load_snowflake_extract.py against a throwaway local ClickHouse (plain HTTP, which the
--no-secure option exists for). Fixtures are fabricated; no test reads real data or a real host.

    python3 -m unittest test_load_snowflake_extract

Needs docker (or podman as `docker`) and the clickhouse-with-goose image; skipped without them.
"""

import contextlib
import csv
import gzip
import io
import json
import os
import tempfile
import unittest
import zlib

import convert_snowflake_extract as converter
import fingerprint
import load_snowflake_extract as driver
import local_clickhouse
from test_convert_snowflake_extract import (
    exclude_unfixtured_args, fake_id, write_fixture_extracts,
)
from test_fingerprint import TENANTS, TIMES, write_varied_activity

PASSWORD = "fake-test-password-7431"
USER = "ps_test_loader"
TABLES = ["patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
          "configuration_audit_events", "hl7_outbound_events", "locations", "photo_events"]
# Tables the fixtures fill (data_import_events is excluded from them) and their row counts.
EXPECTED = {"locations": 2, "patient_audit_events": 2, "activity_events": 4, "face_biometric_events": 2,
            "configuration_audit_events": 1, "hl7_outbound_events": 1}


@unittest.skipUnless(local_clickhouse.container_runtime_available(),
                     "needs docker (or podman as docker) and the clickhouse-with-goose image")
class TestDriver(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.ch = local_clickhouse.LocalClickHouse()
        cls.ch.__enter__()
        try:
            cls.ch.apply_migrations(local_clickhouse.BRONZE_MIGRATIONS)
            grants = ", ".join(f"patient_secure.{t}" for t in TABLES)
            cls.ch.exec_sql(f"CREATE USER {USER} IDENTIFIED WITH sha256_password BY '{PASSWORD}';\n" +
                            "".join(f"GRANT INSERT, SELECT ON patient_secure.{t} TO {USER};\n" for t in TABLES))
        except BaseException:
            cls.ch.__exit__(None, None, None)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.ch.__exit__(None, None, None)

    def setUp(self):
        for t in TABLES:
            self.ch.query(f"TRUNCATE TABLE patient_secure.{t}")
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.input_dir = os.path.join(self._tmp.name, "in")
        self.work_dir = os.path.join(self._tmp.name, "work")
        os.makedirs(self.input_dir)
        write_fixture_extracts(self.input_dir)
        self.env = {"CH_HOST": "127.0.0.1", "CH_USER": USER, "CH_PASSWORD": PASSWORD}

    def count(self, table):
        return int(self.ch.query(f"SELECT count() FROM patient_secure.{table}").strip())

    def counts(self):
        return {t: self.count(t) for t in TABLES if self.count(t)}

    def run_driver(self, *args, env=None, input_dir=True):
        """Returns (exit message or None, stdout, stderr)."""
        argv = [*(["--input-dir", self.input_dir] if input_dir else []), "--work-dir", self.work_dir,
                "--port", str(self.ch.port), "--no-secure", *exclude_unfixtured_args(), *args]
        out, err = io.StringIO(), io.StringIO()
        message = None
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                driver.main(argv, self.env if env is None else env)
            except SystemExit as e:
                message = str(e.code)
        return message, out.getvalue(), err.getvalue()

    def test_dry_run_does_the_preflight_and_a_trial_and_sends_nothing(self):
        message, out, _ = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn(f"as {USER}", out)
        self.assertIn("Nothing was sent", out)
        self.assertEqual(self.counts(), {})
        self.assertFalse(os.path.exists(self.work_dir))     # the trial files live in a temporary directory

    def test_without_yes_nothing_is_inserted(self):
        message, out, _ = self.run_driver()
        self.assertIn("rerun with --yes", message)
        self.assertIn("rows to load", out)                  # the plan is printed first
        self.assertEqual(self.counts(), {})

    def test_load_table_by_table_with_a_count_check_after_each(self):
        message, out, _ = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.counts(), EXPECTED)
        order = [out.index(f"== {t}") for t in
                 ["locations", "patient_audit_events", "activity_events", "face_biometric_events",
                  "configuration_audit_events", "hl7_outbound_events"]]
        self.assertEqual(order, sorted(order))
        self.assertEqual(out.count("checked:"), len(EXPECTED))
        self.assertIn("final report (counts only)", out)
        self.assertIn("DROP USER", out)

    def test_a_table_that_already_has_rows_is_refused_and_nothing_is_loaded(self):
        self.ch.query("INSERT INTO patient_secure.activity_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 1)")
        message, out, _ = self.run_driver("--yes")
        self.assertIn("activity_events (1 rows) already hold rows", message)
        self.assertEqual(self.counts(), {"activity_events": 1})

    def test_allow_nonempty_checks_the_rows_gained(self):
        self.ch.query("INSERT INTO patient_secure.activity_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 1)")
        message, out, _ = self.run_driver("--yes", "--allow-nonempty")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("activity_events"), EXPECTED["activity_events"] + 1)

    def test_a_count_mismatch_stops_at_that_table(self):
        self.assertIsNone(self.run_driver("--dry-run")[0])
        # convert for real, then claim one row more than was written for patient_audit_events
        self.assertIsNone(self.run_driver("--yes", "--tables", "locations")[0])
        for t in TABLES:
            self.ch.query(f"TRUNCATE TABLE patient_secure.{t}")
        report_path = os.path.join(self.work_dir, "conversion-report.json")
        report = json.load(open(report_path))
        for r in report:
            if r["table"] == "patient_audit_events":
                r["rows_written"] += 1
        json.dump(report, open(report_path, "w"))
        message, out, _ = self.run_driver("--yes", "--reuse-converted")
        self.assertIn("patient_audit_events: the conversion wrote 3 rows but patient_secure.patient_audit_events gained 2",
                      message)
        self.assertEqual(self.counts(), {"locations": 2, "patient_audit_events": 2})   # stopped before activity_events

    def test_tables_resumes_with_one_table(self):
        message, out, _ = self.run_driver("--yes", "--tables", "hl7_outbound_events")
        self.assertIsNone(message, out)
        self.assertEqual(self.counts(), {"hl7_outbound_events": 1})

    def test_a_missing_table_and_a_missing_grant_are_named(self):
        self.ch.query("RENAME TABLE patient_secure.hl7_outbound_events TO patient_secure.hl7_outbound_events_away")
        self.addCleanup(self.ch.query, "RENAME TABLE patient_secure.hl7_outbound_events_away TO patient_secure.hl7_outbound_events")
        message, _, _ = self.run_driver("--dry-run")
        self.assertIn("patient_secure.hl7_outbound_events does not exist", message)
        self.ch.query("REVOKE SELECT ON patient_secure.locations FROM " + USER)
        self.addCleanup(self.ch.query, f"GRANT SELECT ON patient_secure.locations TO {USER}")
        message, _, _ = self.run_driver("--dry-run")
        self.assertIn(f"user {USER} cannot SELECT from patient_secure.locations", message)

    def test_wrong_password_fails_without_showing_it(self):
        message, out, err = self.run_driver("--dry-run", env={**self.env, "CH_PASSWORD": "not-the-password-0000"})
        self.assertTrue(message.startswith("ERROR:"))
        self.assertNotIn("not-the-password-0000", message + out + err)

    def test_the_password_is_never_printed_and_never_a_command_line_option(self):
        message, out, err = self.run_driver("--yes")
        self.assertNotIn(PASSWORD, (message or "") + out + err)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            driver.main(["--input-dir", self.input_dir, "--password", "x"], self.env)

    def test_password_file(self):
        path = os.path.join(self._tmp.name, "pw")
        with open(path, "w") as f:
            f.write(PASSWORD + "\n")
        message, out, err = self.run_driver("--dry-run", env={"CH_HOST": "127.0.0.1", "CH_USER": USER,
                                                              "CH_PASSWORD_FILE": path})
        self.assertIsNone(message, out)
        self.assertNotIn(PASSWORD, out + err)

    def test_missing_environment(self):
        for env, needle in [({}, "CH_HOST and CH_USER"), ({"CH_HOST": "h", "CH_USER": "u"}, "CH_PASSWORD_FILE")]:
            message, _, _ = self.run_driver("--dry-run", env=env)
            self.assertIn(needle, message)

    def test_consent_saves_is_not_loaded_by_default(self):
        from test_convert_snowflake_extract import META_HEADER, meta, write_csv
        write_csv(self.input_dir, "patient_audit_consent_saves", META_HEADER + [
            "CONSENT_ID", "FIRST_NAME", "LAST_NAME", "EMAIL", "REQUIRED", "GRANTED", "CONSENT_VERSION", "CREATED_BY",
            "CREATED_AT", "CREATED_TIMESTAMP", "LOCATION_ID"], [
            {**meta("ConsentSaved", "PatientAudit", 30), "FIRST_NAME": "Fakefirst", "EMAIL": "fake@example.invalid",
             "REQUIRED": "True", "GRANTED": "True", "CREATED_TIMESTAMP": "2025-03-04T05:06:07"}])
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("patient_audit_events"), 2)
        self.assertNotIn("WARNING", err)

    def test_an_unclean_work_dir_is_refused(self):
        os.makedirs(self.work_dir)
        open(os.path.join(self.work_dir, "patient_audit_events__ConsentSaved.csv.gz"), "wb").close()
        message, _, _ = self.run_driver("--yes")
        self.assertIn("converted files that this conversion did not write", message)
        self.assertEqual(self.counts(), {})


    # ---- fingerprint -------------------------------------------------------------------------------------

    def convert_into_work_dir(self):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            converter.main(["--input-dir", self.input_dir, "--output-dir", self.work_dir, *exclude_unfixtured_args()])

    def tamper(self, filename, change):
        """Rewrite one converted file: change(header, rows) edits the list of rows (lists of cells) in place."""
        path = os.path.join(self.work_dir, filename)
        with gzip.open(path, "rt", newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        header, body = rows[0], rows[1:]
        change(header, body)
        with gzip.open(path, "wt", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([header, *body])

    def reuse(self, *args):
        return self.run_driver("--yes", "--reuse-converted", *args)

    def assert_nothing_leaked(self, *outputs, extra=()):
        text = "\n".join(o or "" for o in outputs)
        for secret in [PASSWORD, "tenant-alpha", "tenant-beta", *[fake_id(n) for n in range(1, 12)], *extra]:
            self.assertNotIn(secret, text)

    PATIENT_FILE = "patient_audit_events__PatientCreation.csv.gz"

    def test_load_checks_the_fingerprint_of_each_table(self):
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(out.count("fingerprint matches the source files"), len(EXPECTED))
        self.assertIn("(tenant ids, location ids)", out)
        self.assert_nothing_leaked(out, err)

    def test_varied_values_load_and_the_fingerprint_passes(self):
        write_varied_activity(self.input_dir)         # non-ASCII and empty strings, a time before 1970
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("activity_events"), 5)
        self.assert_nothing_leaked(out, err, extra=["ténant", "日本"])

    def test_crc32_in_clickhouse_equals_zlib(self):
        samples = ["", "a", "tenant-alpha", fake_id(7), "ténant", "日本語", "\U0001f600 emoji", "line\nbreak\ttab",
                   "quote'\"back\\slash", "nul\x00byte", "x" * 100_000]
        for text in samples:
            hex_text = text.encode("utf-8").hex()
            got = int(self.ch.query(f"SELECT CRC32(unhex('{hex_text}'))").strip())
            self.assertEqual(got, zlib.crc32(text.encode("utf-8")), repr(text[:20]))
        # the sum is UInt64, and the seconds expression rounds down like fingerprint.whole_seconds
        self.assertEqual(self.ch.query("SELECT toTypeName(sum(CRC32('a')))").strip(), "UInt64")
        for text, ms in [("1969-12-31T23:59:58.5", -1500), ("2025-03-04T05:06:07.999", 1741064767999)]:
            got = int(self.ch.query(f"SELECT {fingerprint._SECONDS.replace('metadata_occurredAt', str(ms))}").strip())
            self.assertEqual(got, fingerprint.whole_seconds(text))

    def failing_load(self, filename, change, *args):
        self.convert_into_work_dir()
        self.tamper(filename, change)
        message, out, err = self.reuse(*args)
        self.assertTrue(message and message.startswith("ERROR:"), out)
        self.assert_nothing_leaked(message, out, err)
        return message

    def column(self, header, name):
        return header.index(name)

    def test_a_missing_row_is_a_count_mismatch_at_that_table(self):
        message = self.failing_load(self.PATIENT_FILE, lambda h, rows: rows.pop())
        self.assertIn("patient_audit_events: the conversion wrote 2 rows but patient_secure.patient_audit_events gained 1",
                      message)
        self.assertEqual(self.counts(), {"locations": 2, "patient_audit_events": 1})

    def test_an_extra_row_is_a_count_mismatch_at_that_table(self):
        message = self.failing_load(self.PATIENT_FILE, lambda h, rows: rows.append(list(rows[0])))
        self.assertIn("patient_audit_events: the conversion wrote 2 rows but patient_secure.patient_audit_events gained 3",
                      message)

    def test_an_altered_event_id_names_event_ids_only(self):
        def change(h, rows):
            rows[0][self.column(h, "metadata_eventId")] = fake_id(99)
        message = self.failing_load(self.PATIENT_FILE, change)
        self.assertIn("patient_audit_events: the row count matched but the fingerprint of the loaded rows differs "
                      "from the source files in: event ids.", message)
        self.assertEqual(self.counts(), {"locations": 2, "patient_audit_events": 2})      # stopped before activity_events

    def test_an_altered_tenant_id_names_tenant_ids_only(self):
        def change(h, rows):
            rows[1][self.column(h, "metadata_tenantId")] = "tenant-gamma"
        message = self.failing_load(self.PATIENT_FILE, change)
        self.assertIn("differs from the source files in: tenant ids.", message)

    def test_a_time_shifted_by_a_second_names_the_times(self):
        def change(h, rows):
            i = self.column(h, "metadata_occurredAt")
            rows[0][i] = str(int(rows[0][i]) + 1000)
        message = self.failing_load(self.PATIENT_FILE, change)
        self.assertIn("differs from the source files in: times, latest time.", message)

    def test_a_duplicated_row_offset_by_a_deleted_one_is_caught_though_the_count_matches(self):
        def change(h, rows):
            rows[1] = list(rows[0])
        message = self.failing_load(self.PATIENT_FILE, change)
        self.assertIn("the row count matched but the fingerprint", message)
        self.assertIn("differs from the source files in: event ids.", message)

    def test_an_altered_location_id_names_location_ids(self):
        def change(h, rows):
            rows[0][self.column(h, "id")] = fake_id(98)
        message = self.failing_load("locations__Location.csv.gz", change)
        self.assertIn("locations: the row count matched but the fingerprint", message)
        self.assertIn("in: location ids.", message)
        self.assertEqual(self.counts(), {"locations": 2})

    def test_allow_nonempty_uses_the_difference_before_and_after(self):
        seed = ("INSERT INTO patient_secure.{t} (metadata_eventId, metadata_tenantId, metadata_occurredAt) "
                "VALUES ('seed-event', 'seed-tenant', 5000)")
        for t in ("activity_events", "patient_audit_events"):
            self.ch.query(seed.format(t=t))
        self.ch.query("INSERT INTO patient_secure.locations (tenant_id, id) VALUES ('seed-tenant', 'seed-id')")
        message, out, err = self.run_driver("--yes", "--allow-nonempty")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("activity_events"), EXPECTED["activity_events"] + 1)
        self.assertEqual(out.count("fingerprint matches the source files"), len(EXPECTED))
        self.assert_nothing_leaked(out, err, extra=["seed-event", "seed-tenant"])

    def test_a_mismatch_in_a_table_that_had_rows_does_not_advise_truncate(self):
        self.ch.query("INSERT INTO patient_secure.patient_audit_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 5000)")
        def change(h, rows):
            rows[0][self.column(h, "metadata_tenantId")] = "tenant-gamma"
        message = self.failing_load(self.PATIENT_FILE, change, "--allow-nonempty")
        self.assertIn("in: tenant ids.", message)
        self.assertIn("held rows before this load, so TRUNCATE would remove them too", message)
        self.assertNotIn("seed-event", message)

    def test_a_report_without_fingerprints_is_refused_before_anything_is_loaded(self):
        self.convert_into_work_dir()
        path = os.path.join(self.work_dir, "conversion-report.json")
        report = json.load(open(path))
        for r in report:
            del r["fingerprint"]
        json.dump(report, open(path, "w"))
        message, out, _ = self.reuse()
        self.assertIn("has no fingerprint in the conversion report", message)
        self.assertEqual(self.counts(), {})

    def test_the_dry_run_runs_the_fingerprint_query_on_every_table(self):
        message, out, _ = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertEqual(out.count("fingerprint query ran"), len(EXPECTED))
        # a user who can count the rows but not read the columns the aggregate needs fails in the dry run
        user_table = "patient_secure.hl7_outbound_events"
        self.ch.query(f"REVOKE SELECT ON {user_table} FROM {USER}")
        self.ch.query(f"GRANT SELECT(metadata_eventId) ON {user_table} TO {USER}")
        self.addCleanup(self.ch.query, f"GRANT INSERT, SELECT ON {user_table} TO {USER}")      # runs last
        self.addCleanup(self.ch.query, f"REVOKE SELECT(metadata_eventId) ON {user_table} FROM {USER}")
        message, _, _ = self.run_driver("--dry-run")
        self.assertIn(f"the user cannot run the fingerprint query on {user_table}", message)


if __name__ == "__main__":
    unittest.main()
