#!/usr/bin/env python3
"""Tests for load_snowflake_extract.py against a throwaway local ClickHouse (plain HTTP, which the
--no-secure option exists for). Fixtures are fabricated; no test reads real data or a real host.

    python3 -m unittest test_load_snowflake_extract

Needs docker (or podman as `docker`) and the clickhouse-with-goose image; skipped without them.
"""

import contextlib
import io
import json
import os
import tempfile
import unittest

import load_snowflake_extract as driver
import local_clickhouse
from test_convert_snowflake_extract import (
    exclude_unfixtured_args, fake_id, write_fixture_extracts,
)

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


if __name__ == "__main__":
    unittest.main()
