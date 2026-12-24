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
import sys
import tempfile
import types
import unittest
from unittest import mock
import zlib

import convert_snowflake_extract as converter
import fingerprint
import load_snowflake_extract as driver
import ch_access
import load_steps
import overlap_load
import local_clickhouse
from test_convert_snowflake_extract import (
    exclude_unfixtured_args, fake_id, foreign_row, write_creations_with_foreign_rows, write_fixture_extracts,
)
from test_fingerprint import TENANTS, TIMES, write_varied_activity

PASSWORD = "fake-test-password-7431"
USER = "ps_test_loader"
TABLES = ["patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
          "configuration_audit_events", "hl7_outbound_events", "locations", "photo_events"]
# Tables the fixtures fill (data_import_events is excluded from them) and their row counts.
EXPECTED = {"locations": 2, "patient_audit_events": 2, "activity_events": 4, "face_biometric_events": 2,
            "configuration_audit_events": 1, "hl7_outbound_events": 1}


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def write_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


class ChildOutput:
    """What the programs a driver run started (the converter) wrote to the terminal."""
    text = ""


@contextlib.contextmanager
def silenced_child_programs():
    """Send file descriptors 1 and 2 to a temporary file for the block, and yield a ChildOutput that holds
    their text afterwards. The converter runs as a child process of the driver and writes straight to the
    terminal, which contextlib.redirect_stdout cannot reach. If the block raises something other than
    SystemExit (a bug in the driver), the text is written back to the real stderr so a failure is not hidden."""
    child_output = ChildOutput()
    sys.stdout.flush()
    sys.stderr.flush()
    saved_stdout, saved_stderr = os.dup(1), os.dup(2)
    with tempfile.TemporaryFile() as sink:
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
        try:
            yield child_output
        except SystemExit:
            raise
        except BaseException:
            _restore_descriptors(saved_stdout, saved_stderr)
            sink.seek(0)
            sys.stderr.write(sink.read().decode("utf-8", errors="replace"))
            raise
        finally:
            _restore_descriptors(saved_stdout, saved_stderr)
            sink.seek(0)
            child_output.text = sink.read().decode("utf-8", errors="replace")


def _restore_descriptors(saved_stdout: int, saved_stderr: int) -> None:
    os.dup2(saved_stdout, 1)
    os.dup2(saved_stderr, 2)


def show_child_output_when_the_conversion_failed(message, child_output):
    """The driver says 'see its message above' when the converter fails; the test never saw that message, so
    write it to stderr. Other errors in these tests are expected refusals and stay quiet."""
    if message and "the conversion failed" in message:
        sys.stderr.write(child_output.text)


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
        self.child_output = ChildOutput()

    def count(self, table):
        return int(self.ch.query(f"SELECT count() FROM patient_secure.{table}").strip())

    def counts(self):
        return {t: self.count(t) for t in TABLES if self.count(t)}

    def run_driver(self, *args, env=None, input_dir=True):
        """Run the driver against the local server. Returns (exit message or None, stdout, stderr) of the driver
        itself; what the converter child process printed is kept in self.child_output."""
        argv = [*(["--input-dir", self.input_dir] if input_dir else []), "--work-dir", self.work_dir,
                "--port", str(self.ch.port), "--no-secure", *exclude_unfixtured_args(), *args]
        out, err = io.StringIO(), io.StringIO()
        message = None
        with silenced_child_programs() as self.child_output, \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                driver.main(argv, self.env if env is None else env)
            except SystemExit as error:
                message = str(error.code)
        show_child_output_when_the_conversion_failed(message, self.child_output)
        return message, out.getvalue(), err.getvalue()

    def test_dry_run_does_the_preflight_and_a_trial_and_sends_nothing(self):
        """The dry run is the safe first command, so it must prove it sends nothing."""
        message, out, _ = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn(f"as {USER}", out)
        self.assertIn("Nothing was sent", out)
        self.assertEqual(self.counts(), {})
        self.assertFalse(os.path.exists(self.work_dir))     # the trial files live in a temporary directory

    def test_each_table_reports_its_position_and_the_check_that_passed(self):
        """A person watching the terminal can tell which table of how many is in progress and which check ran."""
        message, out, _ = self.run_driver("--yes")
        self.assertIsNone(message, out)
        total = len(EXPECTED)
        self.assertIn(f"[1/{total}] locations: loading 2 rows", out)
        self.assertIn(f"[{total}/{total}] hl7_outbound_events: count checked:", out)
        self.assertIn(f"[{total}/{total}] hl7_outbound_events: fingerprint matches the source files", out)

    def test_without_yes_nothing_is_inserted(self):
        """--yes is the explicit consent to send real patient data."""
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
        """A rerun would load every row twice and the loader user cannot TRUNCATE."""
        self.ch.query("INSERT INTO patient_secure.activity_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 1)")
        message, out, _ = self.run_driver("--yes")
        self.assertIn("activity_events (1 rows) already hold rows", message)
        self.assertEqual(self.counts(), {"activity_events": 1})

    def test_allow_nonempty_checks_the_rows_gained(self):
        """With --allow-nonempty the count check compares the gain, not the total."""
        self.ch.query("INSERT INTO patient_secure.activity_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 1)")
        message, out, _ = self.run_driver("--yes", "--allow-nonempty")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("activity_events"), EXPECTED["activity_events"] + 1)

    def test_a_count_mismatch_stops_at_that_table(self):
        """A mismatch must stop the run before any later table is loaded."""
        self.assertIsNone(self.run_driver("--dry-run")[0])
        # convert for real, then claim one row more than was written for patient_audit_events
        self.assertIsNone(self.run_driver("--yes", "--tables", "locations")[0])
        for t in TABLES:
            self.ch.query(f"TRUNCATE TABLE patient_secure.{t}")
        report_path = os.path.join(self.work_dir, "conversion-report.json")
        report = read_json(report_path)
        for entry in report:
            if entry["table"] == "patient_audit_events":
                entry["rows_written"] += 1
        write_json(report_path, report)
        message, out, _ = self.run_driver("--yes", "--reuse-converted")
        self.assertIn("patient_audit_events: the conversion wrote 3 rows but patient_secure.patient_audit_events gained 2",
                      message)
        self.assertEqual(self.counts(), {"locations": 2, "patient_audit_events": 2})   # stopped before activity_events

    def test_tables_loads_only_the_named_table(self):
        """--tables is how a failed table is resumed after an admin has cleaned it."""
        message, out, _ = self.run_driver("--yes", "--tables", "hl7_outbound_events")
        self.assertIsNone(message, out)
        self.assertEqual(self.counts(), {"hl7_outbound_events": 1})

    def test_a_missing_table_and_a_missing_grant_are_named(self):
        """The two most common setup problems must say which table or user."""
        self.ch.query("RENAME TABLE patient_secure.hl7_outbound_events TO patient_secure.hl7_outbound_events_away")
        self.addCleanup(self.ch.query, "RENAME TABLE patient_secure.hl7_outbound_events_away TO patient_secure.hl7_outbound_events")
        message, _, _ = self.run_driver("--dry-run")
        self.assertIn("patient_secure.hl7_outbound_events does not exist", message)
        self.ch.query("REVOKE SELECT ON patient_secure.locations FROM " + USER)
        self.addCleanup(self.ch.query, f"GRANT SELECT ON patient_secure.locations TO {USER}")
        message, _, _ = self.run_driver("--dry-run")
        self.assertIn(f"user {USER} cannot SELECT from patient_secure.locations", message)

    def test_wrong_password_fails_without_showing_it(self):
        """An authentication failure must not echo the password back."""
        message, out, err = self.run_driver("--dry-run", env={**self.env, "CH_PASSWORD": "not-the-password-0000"})
        self.assertTrue(message.startswith("ERROR:"))
        self.assertNotIn("not-the-password-0000", message + out + err)

    def test_the_password_is_never_printed_and_never_a_command_line_option(self):
        """A command-line password would show in the process list and shell history."""
        message, out, err = self.run_driver("--yes")
        self.assertNotIn(PASSWORD, (message or "") + out + err)
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            driver.main(["--input-dir", self.input_dir, "--password", "x"], self.env)

    def test_a_password_file_is_read_and_its_content_is_never_printed(self):
        path = os.path.join(self._tmp.name, "pw")
        with open(path, "w") as f:
            f.write(PASSWORD + "\n")
        message, out, err = self.run_driver("--dry-run", env={"CH_HOST": "127.0.0.1", "CH_USER": USER,
                                                              "CH_PASSWORD_FILE": path})
        self.assertIsNone(message, out)
        self.assertNotIn(PASSWORD, out + err)

    def test_missing_environment_variables_are_named(self):
        """Without a host, user or password the message names what to set."""
        for env, needle in [({}, "CH_HOST and CH_USER"), ({"CH_HOST": "h", "CH_USER": "u"}, "CH_PASSWORD_FILE")]:
            message, _, _ = self.run_driver("--dry-run", env=env)
            self.assertIn(needle, message)

    def test_consent_saves_is_not_loaded_by_default(self):
        """Consent saves hold names and emails and are off unless asked for."""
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

    def test_a_work_dir_holding_files_the_conversion_did_not_write_is_refused(self):
        """The loader loads every .csv.gz in the directory, so a stale file would be loaded too."""
        os.makedirs(self.work_dir)
        open(os.path.join(self.work_dir, "patient_audit_events__ConsentSaved.csv.gz"), "wb").close()
        message, _, _ = self.run_driver("--yes")
        self.assertIn("converted files that this conversion did not write", message)
        self.assertEqual(self.counts(), {})


    # ---- rows of another variant -------------------------------------------------------------------------

    SKIPPED_LINE = ("patient_audit_events__PatientCreation.csv.gz: 2 rows skipped: "
                    "ConfigurationSnapshot/ConfigurationAudit=2")

    def write_creations_with_foreign_rows(self):
        write_creations_with_foreign_rows(self.input_dir, 400, [foreign_row(900), foreign_row(901)])

    def test_skipped_rows_are_shown_under_the_plan_and_only_the_written_rows_load(self):
        """The plan names the skipped rows, the counts and the fingerprint exclude them, and none reaches ClickHouse."""
        self.write_creations_with_foreign_rows()
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        plan = out[out.index("rows to load"):out.index("== locations")]
        self.assertIn("WARNING: rows skipped because their ACTION_TYPE is not the variant", plan)
        self.assertIn(self.SKIPPED_LINE, plan)
        self.assertEqual(self.count("patient_audit_events"), 400)
        self.assertEqual(int(self.ch.query("SELECT count() FROM patient_secure.patient_audit_events WHERE "
                                           f"metadata_eventId IN ('{fake_id(900)}', '{fake_id(901)}')").strip()), 0)
        self.assertIn("patient_audit_events: fingerprint matches the source files", out)
        self.assertIn(self.SKIPPED_LINE, self.child_output.text)         # the converter printed it as well
        self.assert_nothing_leaked(out, err)

    def test_reuse_converted_shows_the_same_warning_from_the_report(self):
        self.write_creations_with_foreign_rows()
        self.convert_into_work_dir()
        message, out, err = self.reuse()
        self.assertIsNone(message, out)
        self.assertIn(self.SKIPPED_LINE, out)
        self.assertEqual(self.count("patient_audit_events"), 400)

    def test_a_report_from_before_the_skip_counter_is_read_without_a_warning(self):
        self.convert_into_work_dir()
        path = os.path.join(self.work_dir, "conversion-report.json")
        report = read_json(path)
        for entry in report:
            entry.pop("rows_other_variant", None)
            entry.pop("other_variant_breakdown", None)
        write_json(path, report)
        message, out, _ = self.reuse()
        self.assertIsNone(message, out)
        self.assertNotIn("rows skipped", out)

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
        """No password, tenant, event id or `extra` value appears in the outputs or in the converter's output."""
        text = "\n".join(o or "" for o in (*outputs, self.child_output.text))
        for secret in [PASSWORD, "tenant-alpha", "tenant-beta", *[fake_id(n) for n in range(1, 12)], *extra]:
            self.assertNotIn(secret, text)

    PATIENT_FILE = "patient_audit_events__PatientCreation.csv.gz"

    def test_load_checks_the_fingerprint_of_each_table(self):
        """The fingerprint check runs once per table, after the count check."""
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(out.count("fingerprint matches the source files"), len(EXPECTED))
        self.assertIn("(tenant ids, location ids)", out)
        self.assert_nothing_leaked(out, err)

    def test_varied_values_load_and_the_fingerprint_passes(self):
        """Non-ASCII, empty values and a time before 1970 must not break the fingerprint comparison."""
        write_varied_activity(self.input_dir)         # non-ASCII and empty strings, a time before 1970
        message, out, err = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.count("activity_events"), 5)
        self.assert_nothing_leaked(out, err, extra=["ténant", "日本"])

    def test_crc32_in_clickhouse_equals_zlib(self):
        """The fingerprint compares CRC32 computed by Python with CRC32 computed by ClickHouse; they must agree for every byte pattern."""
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
        """A truncated file is caught by the count check, before the fingerprint."""
        message = self.failing_load(self.PATIENT_FILE, lambda h, rows: rows.pop())
        self.assertIn("patient_audit_events: the conversion wrote 2 rows but patient_secure.patient_audit_events gained 1",
                      message)
        self.assertEqual(self.counts(), {"locations": 2, "patient_audit_events": 1})

    def test_an_extra_row_is_a_count_mismatch_at_that_table(self):
        """A duplicated file row is caught by the count check."""
        message = self.failing_load(self.PATIENT_FILE, lambda h, rows: rows.append(list(rows[0])))
        self.assertIn("patient_audit_events: the conversion wrote 2 rows but patient_secure.patient_audit_events gained 3",
                      message)

    def test_an_altered_event_id_names_event_ids_only(self):
        """The message must name the component that differs, so the person knows where to look."""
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
        """The fingerprint uses whole seconds, so a one-second shift is visible."""
        def change(h, rows):
            i = self.column(h, "metadata_occurredAt")
            rows[0][i] = str(int(rows[0][i]) + 1000)
        message = self.failing_load(self.PATIENT_FILE, change)
        self.assertIn("differs from the source files in: times, latest time.", message)

    def test_a_duplicated_row_offset_by_a_deleted_one_is_caught_though_the_count_matches(self):
        """The case a bare row count cannot see."""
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
        """Rows already in the table are subtracted out, so the check still holds."""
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
        """TRUNCATE would delete the rows that were there before the load."""
        self.ch.query("INSERT INTO patient_secure.patient_audit_events (metadata_eventId, metadata_tenantId, "
                      "metadata_occurredAt) VALUES ('seed-event', 'seed-tenant', 5000)")
        def change(h, rows):
            rows[0][self.column(h, "metadata_tenantId")] = "tenant-gamma"
        message = self.failing_load(self.PATIENT_FILE, change, "--allow-nonempty")
        self.assertIn("in: tenant ids.", message)
        self.assertIn("held rows before this load, so TRUNCATE would remove them too", message)
        self.assertNotIn("seed-event", message)

    def test_a_report_without_fingerprints_is_refused_before_anything_is_loaded(self):
        """A report from an older converter would otherwise be loaded unchecked."""
        self.convert_into_work_dir()
        path = os.path.join(self.work_dir, "conversion-report.json")
        report = read_json(path)
        for entry in report:
            del entry["fingerprint"]
        write_json(path, report)
        message, out, _ = self.reuse()
        self.assertIn("has no fingerprint in the conversion report", message)
        self.assertEqual(self.counts(), {})

    def test_the_dry_run_runs_the_fingerprint_query_on_every_table(self):
        """A user who can count rows but not read the columns must fail in the dry run, not after loading."""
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


class TestEnvironmentAndErrorText(unittest.TestCase):
    """The parts of the driver that need no server: where the password comes from and what an error may show."""

    def password_file(self, content):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = os.path.join(directory.name, "password")
        with open(path, "w") as f:
            f.write(content)
        return path

    def test_a_password_file_that_beats_the_password_variable_is_announced(self):
        """A stale CH_PASSWORD_FILE silently winning over a corrected CH_PASSWORD is the commonest login problem."""
        env = {"CH_PASSWORD_FILE": self.password_file("from-the-file\n"), "CH_PASSWORD": "from-the-variable"}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            password = ch_access.read_password(env, "CH_PASSWORD_FILE", "CH_PASSWORD")
        self.assertEqual(password, "from-the-file")
        self.assertIn("CH_PASSWORD is set as well and is ignored: CH_PASSWORD_FILE wins", out.getvalue())
        self.assertNotIn("from-the-file", out.getvalue())
        self.assertNotIn("from-the-variable", out.getvalue())

    def test_an_unreadable_password_file_says_what_to_do_and_never_shows_the_password(self):
        env = {"CH_PASSWORD_FILE": "/no/such/password-file", "CH_PASSWORD": "from-the-variable"}
        with self.assertRaises(ch_access.DriverError) as caught, contextlib.redirect_stdout(io.StringIO()):
            ch_access.read_password(env, "CH_PASSWORD_FILE", "CH_PASSWORD")
        self.assertIn("cannot read CH_PASSWORD_FILE", str(caught.exception))
        self.assertIn("unset it to use CH_PASSWORD", str(caught.exception))
        self.assertNotIn("from-the-variable", str(caught.exception))

    def test_a_failed_connection_is_shown_with_its_reason(self):
        """A reset connection or an IP allowlist block must name the host and the reason, not a mask of the words."""
        text = ("connection to ch.example.invalid failed: [Errno 104] Connection reset by peer (the request may "
                "or may not have been applied)")
        self.assertEqual(ch_access.error_summary(text), text)

    def test_a_clickhouse_error_is_shown_as_its_code_name_and_a_mask_only(self):
        """The text of a ClickHouse error can quote the row that failed."""
        text = "HTTP 400: Code: 27. DB::Exception: Cannot parse input: 'secret-value-123' (CANNOT_PARSE_INPUT_ASSERTION_FAILED)"
        shown = ch_access.error_summary(text)
        self.assertIn("ClickHouse error 27", shown)
        self.assertNotIn("secret-value-123", shown)


class LiveSinkConnection:
    """A stand-in for the ClickHouse connection of a table that already holds 100 rows (all older than the
    extract) and receives 7 live rows while the loader inserts the 50 rows of the extract: the capped counts see
    only the loaded rows, the uncapped counts see the live ones too."""

    LOADED = {"count": 50, "event_id_crc_sum": 500, "tenant_crc_sum": 600, "seconds_sum": 7000,
              "seconds_min": 20, "seconds_max": 80}
    BEFORE = {"count": 100, "event_id_crc_sum": 1000, "tenant_crc_sum": 2000, "seconds_sum": 5000,
              "seconds_min": 10, "seconds_max": 90}
    LIVE = {"count": 7, "event_id_crc_sum": 77, "tenant_crc_sum": 88, "seconds_sum": 99999,
            "seconds_min": 500, "seconds_max": 600}

    def __init__(self):
        self.inserted = False
        self.queries = []

    def _row(self, capped: bool) -> dict:
        row = dict(self.BEFORE)
        if self.inserted:
            for key in ("count", "event_id_crc_sum", "tenant_crc_sum", "seconds_sum"):
                row[key] += self.LOADED[key]
                if not capped:
                    row[key] += self.LIVE[key]
        return row

    def query(self, sql, database):
        self.queries.append(sql)
        row = self._row(capped="metadata_occurredAt <=" in sql)
        if sql.startswith("SELECT count(), sum("):
            return "\t".join(str(row[key]) for key in fingerprint.EVENT_KEYS)
        return str(row["count"])


class TestChecksUpToExtractEnd(unittest.TestCase):
    """--checks-up-to-extract-end: rows a live sink writes while the load runs must not fail the checks."""

    def setUp(self):
        self.expected_fp = fingerprint.Fingerprint()
        self.expected_fp.values = dict(LiveSinkConnection.LOADED)
        self.conn = LiveSinkConnection()

    def _load(self, upto_ms=None):
        def insert(*_args):
            self.conn.inserted = True
        with mock.patch.object(load_steps, "insert_table", insert), contextlib.redirect_stdout(io.StringIO()):
            return load_steps.load_table(load_steps.TableLoad(
                {}, self.conn, "unused", "activity_events", "[1/1] activity_events", 50, self.expected_fp, 100,
                upto_ms=upto_ms))

    def test_without_the_bound_live_rows_fail_the_count_check(self):
        with self.assertRaises(ch_access.DriverError) as caught:
            self._load()
        self.assertIn("gained 57", str(caught.exception))

    def test_with_the_bound_live_rows_are_left_out_of_both_checks(self):
        self._load(upto_ms=fingerprint.upper_bound_ms(self.expected_fp))  # the count and the fingerprint pass
        self.assertTrue(all("WHERE metadata_occurredAt <= 80999" in q for q in self.conn.queries), self.conn.queries)

    def test_a_real_difference_below_the_bound_is_still_caught(self):
        self.expected_fp.values["event_id_crc_sum"] += 1  # the loaded ids no longer match what was converted
        with self.assertRaises(ch_access.DriverError) as caught:
            self._load(upto_ms=fingerprint.upper_bound_ms(self.expected_fp))
        self.assertIn("event ids", str(caught.exception))

    def test_the_flag_is_refused_with_a_window_or_overlap(self):
        for overlap, from_ts, until in (("skip", None, None), (None, "2026-01-01 00:00:00", None),
                                        (None, None, "2026-01-01 00:00:00")):
            args = types.SimpleNamespace(from_ts=from_ts, until=until, overlap=overlap,
                                         checks_up_to_extract_end=True)
            with self.assertRaises(ch_access.DriverError) as caught:
                overlap_load.check_options(args)
            self.assertIn("only for a plain load", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
