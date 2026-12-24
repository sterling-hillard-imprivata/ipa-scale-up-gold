#!/usr/bin/env python3
"""Tests for the overlap handling: the converter's --from, --until and --cuts-file, and the driver's
--overlap skip and replace. Fixtures are fabricated; ClickHouse is a throwaway local container (plain HTTP).
Nothing reads a real extract or contacts a real host.

    python3 -m unittest test_overlap

The converter tests need nothing; the driver tests need docker (or podman as `docker`) and the
clickhouse-with-goose image, and are skipped without them.
"""

import contextlib
import io
import json
import os
import shlex
import tempfile
import unittest
from unittest import mock

import convert_snowflake_extract as converter
import load_snowflake_extract as driver
import ch_access
import conversion_report
import load_steps
import overlap_load
import local_clickhouse
from test_convert_snowflake_extract import (
    ACTIVITY_HEADER, CONFIG_HEADER, CREATION_HEADER, IDV_HEADER, MAPPING, Workspace, fake_id, meta, read_output,
    write_csv,
)
from test_load_snowflake_extract import (
    ChildOutput, show_child_output_when_the_conversion_failed, silenced_child_programs,
)

load_clickhouse = driver.load_clickhouse      # the driver puts ../common on the path

FROM, UNTIL = "2025-03-04 05:00:00", "2025-03-04 06:00:00"
FROM_MS, UNTIL_MS = converter.iso_to_epoch_ms(FROM), converter.iso_to_epoch_ms(UNTIL)

# (n, tenant, event time): the activity rows around the window edges, then one older and one newer row
ACTIVITY = [
    (1, "tenant-alpha", "2025-03-04T04:59:59.999000"),     # from - 1 ms
    (2, "tenant-beta", "2025-03-04T05:00:00.000000"),      # from
    (3, "tenant-alpha", "2025-03-04T05:30:00.500000"),     # inside
    (4, "tenant-beta", "2025-03-04T06:00:00.000000"),      # until
    (5, "tenant-alpha", "2025-03-04T06:00:00.001000"),     # until + 1 ms
    (6, "tenant-beta", "2025-03-01T00:00:00"),             # older
    (7, "tenant-alpha", "2025-03-10T00:00:00"),            # newer
]
CREATIONS = [(8, "tenant-alpha", "2025-03-02T00:00:00"), (9, "tenant-beta", "2025-03-09T00:00:00")]
KEPT_SOURCES = {"activity_identifications", "patient_audit_creations"}


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def exclude_args(keep=KEPT_SOURCES, locations=True):
    """Leave every default source out except `keep`, so a run needs only the files these tests write."""
    defaults = {e["source"] for e in MAPPING["entries"] if e["default"]}
    return ["--exclude", *sorted(defaults - set(keep)), *(["locations"] if locations else [])]


def write_extract(directory, activity=ACTIVITY, creations=CREATIONS):
    write_csv(directory, "activity_identifications", ACTIVITY_HEADER, [
        {**meta("Identification", "Activity", n, TENANT_ID=tenant, OCCURRED_AT=at), "CREATED_BY": "c",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "MATCHES": "[]"} for n, tenant, at in activity])
    write_csv(directory, "patient_audit_creations", CREATION_HEADER, [
        {**meta("PatientCreation", "PatientAudit", n, TENANT_ID=tenant, OCCURRED_AT=at),
         "PATIENT_ID": fake_id(500 + n), "CREATED_BY": "c", "CREATED_TIMESTAMP": "2025-03-04T05:06:07",
         "IDENTIFIERS": "[]"} for n, tenant, at in creations])


# ---------------------------------------------------------------------------------------------------------
# The converter
# ---------------------------------------------------------------------------------------------------------

class TestConverterWindow(Workspace):

    def setUp(self):
        super().setUp()
        write_extract(self.input_dir)

    def convert(self, *args):
        out, err = self.run_main(*exclude_args(), *args)
        report = {os.path.basename(entry["path"]): entry for entry in read_json(self.out("conversion-report.json"))}
        return report, out

    def ids(self, filename):
        _, rows = read_output(self.out(filename))
        return sorted(row["metadata_eventId"] for row in rows)

    ACTIVITY_FILE = "activity_events__Identification.csv.gz"

    def test_the_window_keeps_both_ends_at_millisecond_precision(self):
        """A row exactly at from or at until is inside and one millisecond outside either end is not; the driver's delete uses the same rule."""
        report, _ = self.convert("--from", FROM, "--until", UNTIL)
        self.assertEqual(self.ids(self.ACTIVITY_FILE), sorted(fake_id(n) for n in (2, 3, 4)))   # not from-1ms, not until+1ms
        file_report = report[self.ACTIVITY_FILE]
        self.assertEqual((file_report["rows_read"], file_report["rows_written"], file_report["rows_outside_window"], file_report["rows_filtered"]), (7, 3, 4, 0))
        self.assertEqual(file_report["window"], {"from": FROM, "until": UNTIL})
        self.assertIsNone(file_report["cut_before"])

    def test_the_fingerprint_covers_exactly_the_rows_inside_the_window(self):
        """The driver checks the load against this fingerprint, so it must describe only the rows that were written."""
        report, _ = self.convert("--from", FROM, "--until", UNTIL)
        fp = report[self.ACTIVITY_FILE]["fingerprint"]
        self.assertEqual(fp["count"], 3)
        self.assertEqual((fp["seconds_min"], fp["seconds_max"]), (FROM_MS // 1000, UNTIL_MS // 1000))

    def test_a_window_with_one_end_leaves_the_other_end_open(self):
        """--from alone and --until alone are allowed for a skip or plain load."""
        self.convert("--from", FROM)
        self.assertEqual(self.ids(self.ACTIVITY_FILE), sorted(fake_id(n) for n in (2, 3, 4, 5, 7)))
        self.convert("--until", UNTIL)
        self.assertEqual(self.ids(self.ACTIVITY_FILE), sorted(fake_id(n) for n in (1, 2, 3, 4, 6)))

    def test_without_a_window_nothing_is_dropped_and_none_is_recorded(self):
        report, out = self.convert()
        file_report = report[self.ACTIVITY_FILE]
        self.assertEqual((file_report["rows_written"], file_report["rows_outside_window"], file_report["window"], file_report["cut_before"]), (7, 0, None, None))
        self.assertNotIn("outside", out)

    def test_a_cut_is_exclusive_and_applies_with_the_window(self):
        """A skip cut keeps only rows strictly before it, and when a window is given too the stricter bound wins."""
        cuts = os.path.join(self._tmp.name, "cuts.json")
        with open(cuts, "w") as f:
            json.dump({"activity_events": "2025-03-04 05:30:00.500"}, f)
        report, out = self.convert("--cuts-file", cuts)
        self.assertEqual(self.ids(self.ACTIVITY_FILE), sorted(fake_id(n) for n in (1, 2, 6)))   # the row at the cut is not kept
        self.assertEqual(report[self.ACTIVITY_FILE]["cut_before"], "2025-03-04 05:30:00.500")
        self.assertEqual(len(self.ids("patient_audit_events__PatientCreation.csv.gz")), 2)      # no cut for this table
        self.assertIn("only rows before 2025-03-04 05:30:00.500", out)
        self.convert("--cuts-file", cuts, "--from", FROM, "--until", UNTIL)
        self.assertEqual(self.ids(self.ACTIVITY_FILE), [fake_id(2)])

    def test_the_configuration_filter_and_the_window_are_counted_apart(self):
        """rows_filtered and rows_outside_window mean different things in the plan the driver prints."""
        write_csv(self.input_dir, "configuration_audit", CONFIG_HEADER, [
            {**meta("ConfigurationSnapshot", "Configuration", 20, OCCURRED_AT="2025-03-04T05:10:00"), "NAME": "custom-settings",
             "VALUE": json.dumps("{}"), "ACTION": "Update", "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"},
            {**meta("ConfigurationSnapshot", "Configuration", 21, OCCURRED_AT="2025-03-04T05:11:00"), "NAME": "other",
             "VALUE": json.dumps("{}"), "ACTION": "Update", "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"},
            {**meta("ConfigurationSnapshot", "Configuration", 22, OCCURRED_AT="2025-03-09T05:11:00"), "NAME": "custom-settings",
             "VALUE": json.dumps("{}"), "ACTION": "Update", "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"}])
        out, _ = self.run_main(*exclude_args(KEPT_SOURCES | {"configuration_audit"}), "--from", FROM, "--until", UNTIL)
        file_report = {os.path.basename(entry["path"]): entry for entry in read_json(self.out("conversion-report.json"))}[
            "configuration_audit_events__ConfigurationSnapshot.csv.gz"]
        self.assertEqual((file_report["rows_read"], file_report["rows_filtered"], file_report["rows_outside_window"], file_report["rows_written"]), (3, 1, 1, 1))

    def test_the_idv_inquiries_take_the_window_too(self):
        write_csv(self.input_dir, "id_proofing_inquiries", IDV_HEADER, [
            {"INQUIRY_ID": f"inq_{n}", "TEMPLATE_TYPE": "epcs", "STATUS": "SUCCEEDED", "VERIFICATIONS": "[]",
             "OCCURRED_AT": at, "TENANT_ID": "tenant-alpha", "VENDOR_ENVIRONMENT": "prod"}
            for n, at in [(1, "2025-03-04T05:00:00"), (2, "2025-03-04T06:00:00.001"), (3, "2025-03-04T04:59:59.999")]])
        self.run_main(*exclude_args(), "--idv", "--from", FROM, "--until", UNTIL)
        report = {os.path.basename(entry["path"]): entry for entry in read_json(self.out("conversion-report.json"))}
        file_report = report["idv_proofing_events_silver_mv__inquiryCompleted.csv.gz"]
        self.assertEqual((file_report["rows_read"], file_report["rows_written"], file_report["rows_outside_window"]), (3, 1, 2))
        self.assertEqual(file_report["window"], {"from": FROM, "until": UNTIL})

    def test_locations_are_not_windowed(self):
        from test_convert_snowflake_extract import LOCATION_HEADER
        write_csv(self.input_dir, "locations", LOCATION_HEADER, [
            {"ID": fake_id(701), "NAME": "Loc", "IS_ARCHIVED": "False", "CREATED_TIMESTAMP": "2020-01-02T03:04:05",
             "TENANT_ID": "tenant-alpha"}])
        self.run_main(*exclude_args(locations=False), "--from", FROM, "--until", UNTIL)
        report = {os.path.basename(entry["path"]): entry for entry in read_json(self.out("conversion-report.json"))}
        file_report = report["locations__Location.csv.gz"]
        self.assertEqual((file_report["rows_written"], file_report["rows_outside_window"], file_report["window"]), (1, 0, None))

    def test_a_bad_window_option_is_refused_without_quoting_the_value(self):
        """An option value can be a pasted row or secret, so the message names the option and never repeats the text."""
        for args, needle in [(["--from", "2025-03-04"], "--from must look like"),
                             (["--until", "2025-03-04T06:00:00"], "--until must look like"),
                             (["--until", "2025-03-04 06:00:00.5"], "--until must look like"),
                             (["--from", "2025-02-30 00:00:00"], "--from is not a real date"),
                             (["--from", UNTIL, "--until", FROM], "--from is later than --until")]:
            message = self.run_main_expecting_exit(*exclude_args(), *args)
            self.assertIn(needle, message)
            self.assertNotIn(args[1], message)
        self.assertFalse(os.path.exists(self.out("conversion-report.json")))

    def test_bad_cuts_files_are_refused(self):
        """The driver writes the cuts file itself, but a hand-written one must fail with a message naming what is wrong."""
        def cuts_file(content):
            path = os.path.join(self._tmp.name, "bad-cuts.json")
            with open(path, "w") as f:
                f.write(content)
            return path
        for content, needle in [("not json", "cannot read the cuts file"), ("[]", "must hold a JSON object"),
                                ('{"locations": "2025-03-04 05:00:00.000"}', "not a Bronze event table"),
                                ('{"activity_events": "2025-03-04 05:00:00"}', "must be a string like"),
                                ('{"activity_events": 5}', "must be a string like"),
                                ('{"activity_events": "2025-02-30 05:00:00.000"}', "not a real date")]:
            self.assertIn(needle, self.run_main_expecting_exit(*exclude_args(), "--cuts-file", cuts_file(content)))

    def test_an_unreadable_event_time_names_the_column_and_shows_a_mask(self):
        """A time that cannot be parsed must stop the conversion, because the window cannot decide whether to keep the row."""
        write_extract(self.input_dir, activity=[(1, "tenant-alpha", "yesterday-evening")])
        message = self.run_main_expecting_exit(*exclude_args(), "--from", FROM)
        self.assertIn("OCCURRED_AT is not an ISO timestamp, value shape a-a", message)
        self.assertNotIn("yesterday", message)

    def test_a_cut_written_by_format_ms_is_read_back_unchanged(self):
        """The driver writes cuts with format_ms and the converter reads them with parse_cut; they must agree to the millisecond."""
        for text in ["2025-03-04 05:30:00.500", "1969-12-31 23:59:59.999", "1970-01-01 00:00:00.000"]:
            self.assertEqual(converter.format_ms(converter.parse_cut(text, "cut")), text)


# ---------------------------------------------------------------------------------------------------------
# The driver
# ---------------------------------------------------------------------------------------------------------

PASSWORD, USER = "fake-loader-password-5521", "ps_test_loader"
DELETE_PASSWORD, DELETE_USER = "fake-delete-password-8842", "ps_test_deleter"
EVENT_TABLES = list(conversion_report.EVENT_TABLES)
LOADER_TABLES = EVENT_TABLES + ["locations", "photo_events"]


def epoch_ms(text):
    """Epoch milliseconds of an ISO timestamp, computed with the converter's own parser."""
    return converter.iso_to_epoch_ms(text)


@unittest.skipUnless(local_clickhouse.container_runtime_available(),
                     "needs docker (or podman as docker) and the clickhouse-with-goose image")
class TestCountMismatchAdvice(unittest.TestCase):
    """The advice after a count mismatch must never tell an admin to TRUNCATE a table that held other rows."""

    def check(self, rows_before: int, rows_after: int) -> str:
        with mock.patch.object(load_steps, "count_rows", return_value=rows_after):
            with self.assertRaises(ch_access.DriverError) as raised:
                load_steps.check_row_count(load_steps.TableLoad(
                    {}, None, "unused", "activity_events", "[1/1] activity_events", 5, None, rows_before))
        return str(raised.exception)

    def test_an_empty_table_before_the_load_may_be_truncated(self):
        message = self.check(rows_before=0, rows_after=3)
        self.assertIn("TRUNCATE TABLE patient_secure.activity_events", message)

    def test_a_table_that_held_rows_is_not_advised_to_be_truncated(self):
        message = self.check(rows_before=40, rows_after=43)
        self.assertNotIn("TRUNCATE TABLE", message)
        self.assertIn("held 40 rows before this load", message)


class TestDriverOverlap(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.ch = local_clickhouse.LocalClickHouse()
        cls.ch.__enter__()
        try:
            cls.ch.apply_migrations(local_clickhouse.BRONZE_MIGRATIONS)
            sql = f"CREATE USER {USER} IDENTIFIED WITH sha256_password BY '{PASSWORD}';\n"
            sql += f"CREATE USER {DELETE_USER} IDENTIFIED WITH sha256_password BY '{DELETE_PASSWORD}';\n"
            sql += "".join(f"GRANT INSERT, SELECT ON patient_secure.{t} TO {USER};\n" for t in LOADER_TABLES)
            sql += "".join(f"GRANT ALTER DELETE ON patient_secure.{t} TO {DELETE_USER};\n" for t in EVENT_TABLES)
            cls.ch.exec_sql(sql)
        except BaseException:
            cls.ch.__exit__(None, None, None)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.ch.__exit__(None, None, None)

    def setUp(self):
        for t in LOADER_TABLES:
            self.ch.query(f"TRUNCATE TABLE patient_secure.{t}")
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.input_dir = os.path.join(self._tmp.name, "in")
        self.work_dir = os.path.join(self._tmp.name, "work")
        os.makedirs(self.input_dir)
        write_extract(self.input_dir)
        self.env = {"CH_HOST": "127.0.0.1", "CH_USER": USER, "CH_PASSWORD": PASSWORD}
        self.child_output = ChildOutput()
        self.delete_env = {**self.env, "CH_DELETE_USER": DELETE_USER, "CH_DELETE_PASSWORD": DELETE_PASSWORD}

    # ---- helpers
    def seed(self, table, event_id, tenant, at_ms):
        """Insert one row that ClickHouse already holds (a live event) with the given event time."""
        self.ch.query(f"INSERT INTO patient_secure.{table} (metadata_eventId, metadata_tenantId, metadata_occurredAt) "
                      f"VALUES ('{event_id}', '{tenant}', {at_ms})")

    def ids(self, table):
        """The event ids of the table, oldest event first."""
        text = self.ch.query(f"SELECT metadata_eventId FROM patient_secure.{table} "
                             "ORDER BY metadata_occurredAt, metadata_eventId").strip()
        return text.splitlines() if text else []

    def times(self, table):
        text = self.ch.query(f"SELECT metadata_occurredAt FROM patient_secure.{table} ORDER BY 1").strip()
        return [int(x) for x in text.splitlines()]

    def run_driver(self, *args, env=None, keep=KEPT_SOURCES, locations=True):
        """Run the driver against the local server. Returns (exit message or None, stdout, stderr) of the driver
        itself; what the converter child process printed is kept in self.child_output."""
        argv = ["--input-dir", self.input_dir, "--work-dir", self.work_dir, "--port", str(self.ch.port),
                "--no-secure", *exclude_args(keep, locations), *args]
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

    def skip(self, *args, **kw):
        """Run the driver with --overlap skip."""
        return self.run_driver("--overlap", "skip", *args, **kw)

    def replace(self, *args, **kw):
        """Run the driver with --overlap replace for the test window, as the delete user's environment."""
        kw.setdefault("env", self.delete_env)
        return self.run_driver("--overlap", "replace", "--from", FROM, "--until", UNTIL, *args, **kw)

    def delete(self, *args, **kw):
        """A real replace: --delete alone is the go-ahead for the delete and the load."""
        return self.replace("--delete", *args, **kw)

    def assert_nothing_leaked(self, *outputs, extra=()):
        """No password, tenant, event id or seeded value appears in the outputs or in the converter's output."""
        text = "\n".join(o or "" for o in (*outputs, self.child_output.text))
        for secret in [PASSWORD, DELETE_PASSWORD, "tenant-alpha", "tenant-beta", *[fake_id(n) for n in range(1, 12)],
                       "seed-", *extra]:
            self.assertNotIn(secret, text)

    # ---- skip

    def seed_activity_from_the_cut(self):
        """Two live activity events at and after the middle of the window: the earliest one is the skip cut."""
        self.seed("activity_events", "seed-1", "seed-tenant", epoch_ms("2025-03-04T05:30:00.500"))
        self.seed("activity_events", "seed-2", "seed-tenant", epoch_ms("2025-03-20T00:00:00"))

    def test_skip_derives_a_cut_per_table_and_imports_only_older_rows(self):
        """The core of skip mode: rows ClickHouse already holds win, and only older extract rows are added."""
        self.seed_activity_from_the_cut()
        message, out, err = self.skip("--yes")
        self.assertIsNone(message, out)
        # activity_events: earliest existing event 05:30:00.500; only rows strictly older come in
        self.assertEqual(self.ids("activity_events"), [fake_id(6), fake_id(1), fake_id(2), "seed-1", "seed-2"])
        # patient_audit_events is empty: no cut, both rows come in
        self.assertEqual(self.ids("patient_audit_events"), [fake_id(8), fake_id(9)])
        self.assertIn("2025-03-04 05:30:00.500", out)
        self.assertIn("none (empty)", out)
        self.assertIn("fingerprint matches the source files", out)
        self.assertNotIn("skip-load-in-progress", out)
        self.assertFalse(os.path.exists(os.path.join(self.work_dir, overlap_load.IN_PROGRESS_FILE)))
        self.assert_nothing_leaked(out, err)

    def test_skip_with_a_window_keeps_to_the_window_and_loads_nothing_into_a_table_with_no_row_in_it(self):
        """A table the window leaves empty is skipped instead of failing the count check on zero rows."""
        self.seed_activity_from_the_cut()
        message, out, _ = self.skip("--from", FROM, "--until", UNTIL, "--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.ids("activity_events"), [fake_id(2), "seed-1", "seed-2"])    # older than the cut, inside the window
        self.assertEqual(self.ids("patient_audit_events"), [])                              # both rows are outside the window
        self.assertIn("no converted row in the window; nothing to load", out)

    def test_skip_dry_run_shows_the_cuts_and_the_counts_and_sends_nothing(self):
        """The dry run is what a person reads before the real run, so it must print the cut and both counts."""
        self.seed_activity_from_the_cut()
        message, out, err = self.skip("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn("overlap: skip (nothing is deleted)", out)
        self.assertIn("2025-03-04 05:30:00.500", out)
        self.assertIn("Nothing was sent", out)
        self.assertEqual(self.ids("activity_events"), ["seed-1", "seed-2"])
        self.assertEqual(self.ids("patient_audit_events"), [])
        self.assertFalse(os.path.exists(self.work_dir))
        # the table shows 3 rows to import for activity_events and 4 left out (at or after the cut)
        line = next(line for line in out.splitlines() if line.startswith("activity_events") and "2025-03-04 05:30" in line)
        self.assertEqual(line.split()[-2:], ["3", "4"])
        self.assert_nothing_leaked(out, err)

    def test_skip_dry_run_on_a_window_with_no_row_to_import_still_parses_the_files(self):
        message, out, _ = self.skip("--from", "2025-03-05 00:00:00", "--until", "2025-03-05 01:00:00", "--dry-run")
        self.assertIsNone(message, out)
        self.assertIn("Nothing was sent", out)

    def test_skip_without_yes_converts_and_stops(self):
        """Without --yes the run ends after the plan, with the exact flag to add."""
        self.seed_activity_from_the_cut()
        message, out, _ = self.skip()
        self.assertIn("rerun with --yes", message)
        self.assertEqual(self.ids("activity_events"), ["seed-1", "seed-2"])

    def test_skip_reuse_refuses_files_when_an_older_event_has_arrived_since_the_conversion(self):
        """Reused files were cut at the old earliest event; an older row now in ClickHouse would be duplicated by them."""
        self.seed_activity_from_the_cut()
        self.assertIn("rerun with --yes", self.skip()[0])               # converts with the cut 05:30:00.500
        self.seed("activity_events", "seed-0", "seed-tenant", epoch_ms("2025-03-03T00:00:00"))   # now an older event exists
        message, out, _ = self.skip("--reuse-converted", "--yes")
        self.assertIn("activity_events: the earliest event in ClickHouse is now older than the cut the conversion "
                      "used (2025-03-04 05:30:00.500)", message)
        self.assertEqual(self.ids("activity_events"), ["seed-0", "seed-1", "seed-2"])
        self.assertEqual(self.ids("patient_audit_events"), [])

    def test_skip_reuse_refuses_files_converted_while_the_table_was_empty(self):
        """Files converted without a cut would duplicate whatever the table holds now."""
        self.assertIn("rerun with --yes", self.skip()[0])               # activity_events empty: no cut
        self.seed_activity_from_the_cut()
        message, _, _ = self.skip("--reuse-converted", "--yes")
        self.assertIn("activity_events: it was empty when the files were converted and holds rows now", message)

    def test_skip_reuse_loads_when_nothing_changed(self):
        self.seed_activity_from_the_cut()
        self.assertIn("rerun with --yes", self.skip()[0])
        message, out, _ = self.skip("--reuse-converted", "--yes")
        self.assertIsNone(message, out)
        self.assertEqual(len(self.ids("activity_events")), 5)

    def test_a_failed_skip_load_leaves_a_marker_that_stops_a_rerun_until_an_admin_cleans_up(self):
        """A rerun after a partial skip load would derive a new, older cut from the partial rows and skip what was never loaded."""
        self.seed_activity_from_the_cut()
        self.assertIn("rerun with --yes", self.skip()[0])
        report_path = os.path.join(self.work_dir, "conversion-report.json")
        report = read_json(report_path)
        for entry in report:
            if entry["table"] == "activity_events":
                entry["rows_written"] += 1                                    # claim one row more than was written
        with open(report_path, "w") as f:
            json.dump(report, f)
        message, out, err = self.skip("--reuse-converted", "--yes")
        cut_ms = epoch_ms("2025-03-04T05:30:00.500")
        self.assertIn("the conversion wrote 4 rows but patient_secure.activity_events gained 3", message)
        self.assertIn(f"ALTER TABLE patient_secure.activity_events DELETE WHERE metadata_occurredAt < {cut_ms}", message)
        self.assertTrue(os.path.exists(os.path.join(self.work_dir, overlap_load.IN_PROGRESS_FILE)))
        # a rerun is refused, with or without the converted files
        for extra in ([], ["--reuse-converted"]):
            again, _, _ = self.skip("--yes", *extra)
            self.assertIn("skip-load-in-progress.json exists", again)
        # the admin's cleanup, exactly as the message says, then the marker goes and a fresh conversion loads the lot
        self.ch.query(f"ALTER TABLE patient_secure.activity_events DELETE WHERE metadata_occurredAt < {cut_ms} "
                      "SETTINGS mutations_sync = 2")
        os.unlink(os.path.join(self.work_dir, overlap_load.IN_PROGRESS_FILE))
        self.assertEqual(self.ids("activity_events"), ["seed-1", "seed-2"])
        message, out, _ = self.skip("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(self.ids("activity_events"), [fake_id(6), fake_id(1), fake_id(2), "seed-1", "seed-2"])

    def test_a_window_alone_refuses_a_table_with_rows_in_it_but_allows_rows_outside(self):
        """The duplicate guard of a plain --from/--until load looks only inside the window."""
        self.seed("activity_events", "seed-out", "seed-tenant", epoch_ms("2025-03-20T00:00:00"))
        message, out, _ = self.run_driver("--from", FROM, "--until", UNTIL, "--yes")
        self.assertIsNone(message, out)                               # only a row outside the window: allowed
        self.assertEqual(self.ids("activity_events"), [fake_id(2), fake_id(3), fake_id(4), "seed-out"])
        message, out, _ = self.run_driver("--from", FROM, "--until", UNTIL, "--yes")      # the window is now filled
        self.assertIn("activity_events (3 rows inside the window) already holds rows in the window", message)
        self.assertEqual(len(self.ids("activity_events")), 4)

    def test_without_any_overlap_option_a_table_with_rows_is_still_refused(self):
        """The original rule for a plain load must be unchanged by the overlap options."""
        self.seed("activity_events", "seed-out", "seed-tenant", epoch_ms("2025-03-20T00:00:00"))
        message, _, _ = self.run_driver("--yes")
        self.assertIn("activity_events (1 rows) already hold rows", message)

    def test_locations_keep_the_old_rule_in_the_overlap_modes(self):
        """Locations has no event time, so a window cannot make loading it twice safe."""
        from test_convert_snowflake_extract import LOCATION_HEADER
        write_csv(self.input_dir, "locations", LOCATION_HEADER, [
            {"ID": fake_id(701), "NAME": "Loc", "IS_ARCHIVED": "False", "CREATED_TIMESTAMP": "2020-01-02T03:04:05",
             "TENANT_ID": "tenant-alpha"}])
        self.ch.query("INSERT INTO patient_secure.locations (tenant_id, id) VALUES ('seed-tenant', 'seed-id')")
        message, out, _ = self.skip("--yes", locations=False)
        self.assertIn("locations (1 rows) already holds rows. It has no event time", message)
        message, out, _ = self.skip("--yes", "--tables", "activity_events", locations=False)
        self.assertIsNone(message, out)

    # ---- replace

    def seed_window(self, table="activity_events"):
        """Seven rows of other tenants around the window: kept at from-1ms, until+1ms, older, newer; deleted at
        from, inside, until."""
        for name, tenant, at_ms in [("keep-before", "seed-tenant-a", FROM_MS - 1), ("gone-from", "seed-tenant-a", FROM_MS),
                                    ("gone-inside", "seed-tenant-b", FROM_MS + 900_000),
                                    ("gone-until", "seed-tenant-b", UNTIL_MS), ("keep-after", "seed-tenant-a", UNTIL_MS + 1),
                                    ("keep-older", "seed-tenant-b", epoch_ms("2025-02-01T00:00:00")),
                                    ("keep-newer", "seed-tenant-a", epoch_ms("2025-04-01T00:00:00"))]:
            self.seed(table, "seed-" + name, tenant, at_ms)

    KEPT = ["seed-keep-older", "seed-keep-before", "seed-keep-after", "seed-keep-newer"]

    def test_the_replace_dry_run_prints_counts_and_the_real_command_and_deletes_nothing(self):
        """Guard: without --delete a replace only reports; the person must read the counts before the delete."""
        self.seed_window()
        message, out, err = self.replace()
        self.assertIsNone(message, out)
        plan = out.split("overlap: replace")[1]
        row = next(line for line in plan.splitlines() if line.startswith("activity_events"))
        self.assertEqual(row.split()[-2:], ["3", "3"])                    # 3 to delete, 3 replacing
        self.assertIn("--delete", out.split("Nothing was deleted")[1])    # the command to run next
        self.assertIn("127.0.0.1", out)
        self.assertIn("database patient_secure", out)
        self.assertIn("Nothing was deleted and nothing was loaded", out)
        self.assertEqual(len(self.ids("activity_events")), 7)
        self.assertEqual(self.ids("patient_audit_events"), [])
        self.assert_nothing_leaked(out, err)

    def printed_command(self, out):
        """The command line the replace dry run tells the operator to run, as the arguments after the script name."""
        line = out.split("run:\n\n")[1].splitlines()[0].strip()
        words = shlex.split(line)
        self.assertEqual(words[:2], ["python3", "load_snowflake_extract.py"])
        return words[2:]

    def test_the_replace_dry_run_prints_the_real_command_without_a_password_and_it_works(self):
        """The printed command is the dry run's arguments plus --delete and --reuse-converted, and running it deletes and loads."""
        self.seed_window()
        message, out, err = self.replace()
        self.assertIsNone(message, out)
        command = self.printed_command(out)
        for needed in ("--overlap", "replace", "--from", FROM, "--until", UNTIL, "--delete", "--reuse-converted"):
            self.assertIn(needed, command)
        self.assertNotIn("--yes", command)
        self.assert_nothing_leaked(out, err)
        # run exactly what was printed, as the delete user's environment
        run_out, run_err = io.StringIO(), io.StringIO()
        with silenced_child_programs(), contextlib.redirect_stdout(run_out), contextlib.redirect_stderr(run_err):
            driver.main(command, self.delete_env)
        self.assertEqual(sorted(self.ids("activity_events")),
                         sorted(self.KEPT + [fake_id(2), fake_id(3), fake_id(4)]))
        self.assert_nothing_leaked(run_out.getvalue(), run_err.getvalue())

    def test_delete_alone_deletes_and_loads_without_yes_or_a_confirmation(self):
        """--delete is the go-ahead for the whole run; --yes is accepted but changes nothing."""
        self.seed_window()
        message, out, err = self.replace("--delete")
        self.assertIsNone(message, out)
        self.assertIn("deleted 3 rows", out)
        self.assertEqual(sorted(self.ids("activity_events")),
                         sorted(self.KEPT + [fake_id(2), fake_id(3), fake_id(4)]))
        self.assert_nothing_leaked(out, err)
        message, out, _ = self.replace("--delete", "--yes", "--reuse-converted")     # --yes is harmless here
        self.assertIsNone(message, out)
        self.assertEqual(len(self.ids("activity_events")), 7)

    def test_replace_without_delete_deletes_and_loads_nothing_even_with_yes(self):
        """Guard: only --delete makes a replace real; --yes alone is still the dry run."""
        self.seed_window()
        message, out, _ = self.replace("--yes")
        self.assertIsNone(message, out)
        self.assertIn("Nothing was deleted and nothing was loaded", out)
        self.assertEqual(len(self.ids("activity_events")), 7)
        self.assertEqual(self.ids("patient_audit_events"), [])

    def test_confirm_delete_is_an_unknown_option(self):
        """The removed option is not kept as an alias: argparse rejects it with exit status 2 before anything runs."""
        self.seed_window()
        with self.assertRaises(SystemExit) as raised, contextlib.redirect_stderr(io.StringIO()) as err:
            driver.main(["--overlap", "replace", "--from", FROM, "--until", UNTIL, "--delete",
                         "--confirm-delete", f"{FROM}/{UNTIL}"], self.delete_env)
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("unrecognized arguments: --confirm-delete", err.getvalue())
        self.assertEqual(len(self.ids("activity_events")), 7)

    def test_the_removed_flag_is_in_neither_the_dry_run_output_nor_the_readme_commands(self):
        """The old confirmation must not be printed or documented anywhere an operator copies commands from."""
        self.seed_window()
        _, out, err = self.replace()
        self.assertNotIn("confirm-delete", out + err)
        with open(os.path.join(os.path.dirname(os.path.abspath(driver.__file__)), "README.md"), encoding="utf-8") as f:
            commands = [line for line in f if "load_snowflake_extract.py" in line]
        self.assertTrue(commands)
        self.assertEqual([line for line in commands if "confirm-delete" in line], [])

    def test_replace_with_dry_run_converts_into_a_temporary_directory_and_leaves_no_files(self):
        """A dry run must not leave real patient data in the work directory."""
        self.seed_window()
        message, out, _ = self.replace("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn("Nothing was sent and nothing was deleted", out)
        self.assertFalse(os.path.exists(self.work_dir))
        self.assertEqual(len(self.ids("activity_events")), 7)

    def test_delete_is_refused_with_a_dry_run_or_a_trial(self):
        """Guard: a dry run and a trial never delete, so --delete cannot be combined with them."""
        self.seed_window()
        for flag in (["--dry-run"], ["--limit-rows", "2"]):
            message, _, _ = self.delete(*flag)
            self.assertIn("cannot be combined with --dry-run or --limit-rows", message, flag)
            self.assertEqual(len(self.ids("activity_events")), 7, flag)

    def test_delete_without_the_delete_user_is_refused_before_anything_is_read(self):
        """Guard: --delete with no delete user in the environment stops before a file is read or a connection opened."""
        self.seed_window()
        with mock.patch.object(driver.load_clickhouse, "Connection", side_effect=AssertionError("connected")) as connect:
            message, _, _ = self.replace("--delete", env=self.env)
        self.assertIn("set CH_DELETE_USER", message)
        connect.assert_not_called()
        self.assertFalse(os.path.exists(self.work_dir))                 # nothing was converted either
        self.assertEqual(len(self.ids("activity_events")), 7)

    def test_option_misuse_is_refused_before_anything_is_read_or_connected(self):
        """Guard: every bad overlap option fails before a file is read or a connection is opened."""
        for args, needle in [(["--overlap", "replace"], "needs both --from and --until"),
                             (["--overlap", "replace", "--from", FROM], "needs both --from and --until"),
                             (["--overlap", "replace", "--from", UNTIL, "--until", FROM], "--from is later than --until"),
                             (["--overlap", "replace", "--from", FROM, "--until", "2999-01-01 00:00:00"], "in the future"),
                             (["--overlap", "skip", "--delete"], "--delete is only for --overlap replace"),
                             (["--delete"], "--delete is only for --overlap replace"),
                             (["--overlap", "skip", "--allow-empty-replacement"], "only for --overlap replace"),
                             (["--from", "yesterday"], "--from must look like")]:
            message, _, _ = self.run_driver(*args)
            self.assertIn(needle, message, args)
        message, _, _ = self.delete("--dry-run")
        self.assertIn("cannot be combined with --dry-run", message)

    def test_replace_deletes_exactly_the_window_and_loads_the_extracts_rows(self):
        """The end-to-end replace: rows inside the window go, rows outside stay, and the extract's rows are loaded and verified."""
        self.seed_window()
        self.assertIsNone(self.replace()[0])                              # dry run: converts into the work dir
        message, out, err = self.delete("--reuse-converted")
        self.assertIsNone(message, out)
        kept = set(self.KEPT)
        self.assertEqual(set(self.ids("activity_events")), kept | {fake_id(2), fake_id(3), fake_id(4)})
        self.assertEqual(len(self.ids("activity_events")), 7)
        self.assertIn("deleted 3 rows; none is left in the window", out)
        self.assertIn("fingerprint matches the source files", out)        # the table kept 4 older and newer rows
        self.assertIn("DROP USER on the loader user and the delete user", out)
        self.assert_nothing_leaked(out, err)

    def test_replace_names_the_table_and_step_it_is_in(self):
        """During a long delete the terminal must say which table of how many is being deleted from and as whom."""
        self.seed_window()
        message, out, _ = self.delete()
        self.assertIsNone(message, out)
        self.assertIn(f"[2/2] activity_events: deleting 3 rows in the window as {DELETE_USER}", out)
        self.assertIn("[2/2] activity_events: deleted 3 rows; none is left in the window", out)
        self.assertIn("[1/2] patient_audit_events: no row in the window; nothing to delete", out)

    def test_replace_without_reuse_converts_and_deletes_in_one_run(self):
        self.seed_window()
        message, out, _ = self.delete()
        self.assertIsNone(message, out)
        self.assertEqual(set(self.ids("activity_events")), set(self.KEPT) | {fake_id(2), fake_id(3), fake_id(4)})

    def test_rows_of_other_tenants_in_the_window_are_deleted(self):
        """A time window deletes every tenant's rows in it, which the README warns about."""
        self.seed_window()
        self.assertIsNone(self.delete()[0])
        remaining = self.ch.query("SELECT DISTINCT metadata_tenantId FROM patient_secure.activity_events "
                                  f"WHERE metadata_occurredAt BETWEEN {FROM_MS} AND {UNTIL_MS} ORDER BY 1").split()
        self.assertEqual(remaining, ["tenant-alpha", "tenant-beta"])      # only the extract's rows are left in the window

    def test_rows_of_the_extract_at_the_window_edges_follow_the_same_inclusive_rule(self):
        """The converter's filter and the delete's SQL must agree at from and until."""
        self.assertIsNone(self.delete()[0])
        self.assertEqual(self.ids("activity_events"), [fake_id(2), fake_id(3), fake_id(4)])   # not from-1ms, not until+1ms
        self.assertEqual(self.times("activity_events"), [FROM_MS, FROM_MS + 1_800_500, UNTIL_MS])

    def test_the_loader_user_cannot_delete_and_the_delete_user_can(self):
        """Guard: the loader user must never be able to delete, and the delete user needs only ALTER DELETE."""
        self.seed_window()
        loader = load_clickhouse.Connection("127.0.0.1", self.ch.port, USER, PASSWORD, False)
        deleter = load_clickhouse.Connection("127.0.0.1", self.ch.port, DELETE_USER, DELETE_PASSWORD, False)
        statement = ("ALTER TABLE patient_secure.activity_events DELETE WHERE metadata_occurredAt = "
                     f"{FROM_MS} SETTINGS mutations_sync = 2")
        with self.assertRaises(RuntimeError) as denied:
            loader.query(statement, "patient_secure")
        self.assertIn("ACCESS_DENIED", str(denied.exception))
        with self.assertRaises(RuntimeError) as denied:
            loader.query("DELETE FROM patient_secure.activity_events WHERE metadata_occurredAt = 1", "patient_secure")
        self.assertIn("ACCESS_DENIED", str(denied.exception))
        self.assertEqual(len(self.ids("activity_events")), 7)
        deleter.query(statement, "patient_secure")
        self.assertEqual(len(self.ids("activity_events")), 6)
        # the delete user has only that privilege: no read, no insert, no delete on a table outside the six
        for sql in ["SELECT count() FROM patient_secure.activity_events",
                    "INSERT INTO patient_secure.activity_events (metadata_eventId) VALUES ('x')",
                    "ALTER TABLE patient_secure.locations DELETE WHERE 1"]:
            with self.assertRaises(RuntimeError, msg=sql):
                deleter.query(sql, "patient_secure")

    def test_a_delete_that_leaves_rows_in_the_window_stops_before_the_load(self):
        """Guard: after the delete the window must be empty, or loading would duplicate the survivors."""
        self.seed_window()
        original = load_clickhouse.Connection.query

        def ignore_alter(conn, sql, database=None):
            return "" if sql.startswith("ALTER TABLE") else original(conn, sql, database)

        with mock.patch.object(load_clickhouse.Connection, "query", ignore_alter):
            message, out, _ = self.delete()
        self.assertIn("activity_events: 3 rows are still inside the window after the delete", message)
        self.assertEqual(len(self.ids("activity_events")), 7)             # nothing loaded either
        self.assertEqual(self.ids("patient_audit_events"), [])

    def test_replace_refuses_a_table_with_no_replacement_rows_before_any_delete(self):
        """Guard: an empty replacement usually means a wrong window or wrong files, and the delete has no undo."""
        self.seed_window()
        write_extract(self.input_dir, activity=[(n, t, "2025-03-01T00:00:00") for n, t, _ in ACTIVITY])   # none in the window
        message, out, err = self.replace()
        self.assertIsNone(message, out)                                    # the dry run shows it
        self.assertIn("WARNING: activity_events: 3 rows would be deleted and the extract holds no row in the window", out)
        message, out, _ = self.delete()
        self.assertIn("activity_events: the extract holds no row in the window to replace", message)
        self.assertIn("--allow-empty-replacement", message)
        self.assertEqual(len(self.ids("activity_events")), 7)
        message, out, _ = self.delete("--allow-empty-replacement")
        self.assertIsNone(message, out)
        self.assertEqual(sorted(self.ids("activity_events")), sorted(self.KEPT))     # deleted, and nothing replaces it

    def test_a_table_with_nothing_in_the_window_on_either_side_is_left_alone(self):
        self.assertIsNone(self.delete()[0])                                # patient_audit_events: no row either side

    def test_a_large_delete_against_a_small_replacement_warns_but_goes_on_once_confirmed(self):
        """The 2x warning is advice, not a refusal: the confirmed window is the person's decision."""
        for n in range(7):
            self.seed("activity_events", f"seed-bulk-{n}", "seed-tenant", FROM_MS + 1000 * n)
        message, out, _ = self.replace()
        self.assertIn("WARNING: activity_events: 7 rows would be deleted but only 3 replace them (more than 2x)", out)
        message, out, _ = self.delete()
        self.assertIsNone(message, out)
        self.assertIn("WARNING: activity_events: 7 rows would be deleted", out)
        self.assertEqual(len(self.ids("activity_events")), 3)

    def test_a_failure_between_the_delete_and_the_load_is_recovered_by_running_the_same_command_again(self):
        """Replace is idempotent, so no admin step is needed after a failure."""
        self.seed_window()
        self.assertIsNone(self.replace()[0])
        report_path = os.path.join(self.work_dir, "conversion-report.json")
        report = read_json(report_path)
        for entry in report:
            if entry["table"] == "activity_events":
                entry["rows_written"] += 1
        with open(report_path, "w") as f:
            json.dump(report, f)
        message, out, _ = self.delete("--reuse-converted")
        self.assertIn("the conversion wrote 4 rows but patient_secure.activity_events gained 3", message)
        self.assertIn("Run the same command again for this table (--tables activity_events)", message)
        self.assertEqual(len(self.ids("activity_events")), 4 + 3)          # old window rows gone, new ones in
        # the same command again (converting afresh): the delete is repeated, then the window is loaded once
        message, out, _ = self.delete("--tables", "activity_events")
        self.assertIsNone(message, out)
        self.assertEqual(sorted(self.ids("activity_events")),
                         sorted(self.KEPT + [fake_id(2), fake_id(3), fake_id(4)]))
        self.assertIn("deleted 3 rows", out)
        # and once more: a rerun of a finished replace changes nothing
        message, out, _ = self.delete("--tables", "activity_events")
        self.assertIsNone(message, out)
        self.assertEqual(sorted(self.ids("activity_events")),
                         sorted(self.KEPT + [fake_id(2), fake_id(3), fake_id(4)]))

    def test_the_window_is_recorded_and_a_different_window_or_none_refuses_reused_files(self):
        """Reused files made for another window would delete one range and load another."""
        self.assertIsNone(self.replace()[0])
        report = read_json(os.path.join(self.work_dir, "conversion-report.json"))
        self.assertTrue(all(entry["window"] == {"from": FROM, "until": UNTIL} for entry in report))
        other = ["--overlap", "replace", "--from", FROM, "--until", "2025-03-04 06:00:01", "--delete",
                 "--reuse-converted"]
        message, _, _ = self.run_driver(*other, env=self.delete_env)
        self.assertIn(f"were made for from {FROM} until {UNTIL}, not the requested window (from {FROM} until "
                      "2025-03-04 06:00:01)", message)
        message, _, _ = self.run_driver("--yes", "--reuse-converted")      # no window at all
        self.assertIn("were made for an event-time window", message)
        message, _, _ = self.skip("--yes", "--reuse-converted")
        self.assertIn("were made for from", message)
        self.assertEqual(self.ids("activity_events"), [])

    def test_reused_files_made_without_a_window_are_refused_when_a_window_is_requested(self):
        """Files with rows outside the window would be loaded into it."""
        self.assertIn("rerun with --yes", self.run_driver()[0])           # the plain conversion, as today
        message, _, _ = self.delete("--reuse-converted")
        self.assertIn("were made for no window, not the requested window", message)

    def test_the_default_run_without_overlap_options_is_unchanged(self):
        """The overlap options must not alter a plain load."""
        message, out, _ = self.run_driver("--yes")
        self.assertIsNone(message, out)
        self.assertEqual(len(self.ids("activity_events")), 7)
        self.assertNotIn("overlap", out)
        report = read_json(os.path.join(self.work_dir, "conversion-report.json"))
        self.assertTrue(all(entry["window"] is None and entry["cut_before"] is None for entry in report))
        message, out, _ = self.run_driver("--yes", "--reuse-converted")
        self.assertIn("already hold rows", message)

    def test_locations_in_a_replace_follow_the_old_rule(self):
        """A replace must not delete anything while locations would be refused."""
        from test_convert_snowflake_extract import LOCATION_HEADER
        write_csv(self.input_dir, "locations", LOCATION_HEADER, [
            {"ID": fake_id(701), "NAME": "Loc", "IS_ARCHIVED": "False", "CREATED_TIMESTAMP": "2020-01-02T03:04:05",
             "TENANT_ID": "tenant-alpha"}])
        self.ch.query("INSERT INTO patient_secure.locations (tenant_id, id) VALUES ('seed-tenant', 'seed-id')")
        self.seed_window()
        message, _, _ = self.delete(locations=False)
        self.assertIn("locations (1 rows) already holds rows. It has no event time", message)
        self.assertEqual(len(self.ids("activity_events")), 7)              # nothing was deleted
        self.ch.query("TRUNCATE TABLE patient_secure.locations")
        message, out, _ = self.delete(locations=False)
        self.assertIsNone(message, out)
        self.assertEqual(int(self.ch.query("SELECT count() FROM patient_secure.locations")), 1)

    def test_only_the_six_event_tables_can_ever_be_deleted_from(self):
        """Guard: the table name in a DELETE comes from a fixed list, so no argument or file name can reach it."""
        deleter = load_clickhouse.Connection("127.0.0.1", self.ch.port, DELETE_USER, DELETE_PASSWORD, False)
        loader = load_clickhouse.Connection("127.0.0.1", self.ch.port, USER, PASSWORD, False)
        window = overlap_load.Window(FROM, UNTIL)
        for table in ["locations", "photo_events", "goose_db_version", "activity_events; DROP TABLE x"]:
            with self.assertRaises(ch_access.DriverError, msg=table):
                overlap_load.delete_window(loader, deleter, table, window, "u")
            with self.assertRaises(ch_access.DriverError, msg=table):
                overlap_load.check_delete_grants(deleter, [table])
        message, _, _ = self.replace(keep=KEPT_SOURCES | {"face_biometric_photos"})
        self.assertIn("--overlap replace deletes only from", message)

    def test_replace_refuses_to_start_without_a_distinct_delete_user(self):
        """Guard: the loader user must never hold delete rights, so the delete user is a different user with its own variables."""
        self.seed_window()
        for env, needle in [(self.env, "set CH_DELETE_USER"),
                            ({**self.env, "CH_DELETE_USER": USER, "CH_DELETE_PASSWORD": "x"}, "same as CH_USER"),
                            ({**self.env, "CH_DELETE_USER": DELETE_USER}, "set CH_DELETE_PASSWORD_FILE")]:
            message, out, err = self.delete(env=env)
            self.assertIn(needle, message)
            self.assertEqual(len(self.ids("activity_events")), 7)
            self.assert_nothing_leaked(message, out, err)

    def test_the_delete_password_file_wins_and_a_bad_one_is_named_without_the_password(self):
        """The delete password follows the same rules as the loader's, and an error never shows it."""
        self.seed_window()
        path = os.path.join(self._tmp.name, "delete-pw")
        with open(path, "w") as f:
            f.write(DELETE_PASSWORD + "\n")
        env = {**self.env, "CH_DELETE_USER": DELETE_USER, "CH_DELETE_PASSWORD_FILE": path, "CH_DELETE_PASSWORD": "wrong"}
        message, out, err = self.delete(env=env)
        self.assertIsNone(message, out)                                    # the file's password was used
        self.assert_nothing_leaked(out, err)
        env["CH_DELETE_PASSWORD_FILE"] = os.path.join(self._tmp.name, "no-such-file")
        message, out, err = self.delete(env=env)
        self.assertIn("cannot read CH_DELETE_PASSWORD_FILE", message)
        self.assertNotIn("wrong", message)
        self.assertNotIn(DELETE_PASSWORD, message + out + err)

    def test_a_wrong_delete_password_stops_before_the_first_delete_without_showing_it(self):
        """A wrong delete password must be found by the grant check, before any table is touched."""
        self.seed_window()
        env = {**self.env, "CH_DELETE_USER": DELETE_USER, "CH_DELETE_PASSWORD": "not-the-delete-password-1"}
        message, out, err = self.delete(env=env)
        self.assertTrue(message.startswith("ERROR:"))
        self.assertNotIn("not-the-delete-password-1", message + out + err)
        self.assertEqual(len(self.ids("activity_events")), 7)

    def test_a_delete_user_without_the_privilege_is_found_before_any_delete(self):
        """Guard: a missing grant on the last table must not be discovered after the first tables were deleted."""
        self.seed_window()
        self.ch.query(f"REVOKE ALTER DELETE ON patient_secure.patient_audit_events FROM {DELETE_USER}")
        self.addCleanup(self.ch.query, f"GRANT ALTER DELETE ON patient_secure.patient_audit_events TO {DELETE_USER}")
        message, out, _ = self.delete()
        self.assertIn(f"the delete user {DELETE_USER} lacks ALTER DELETE on patient_secure.patient_audit_events", message)
        self.assertEqual(len(self.ids("activity_events")), 7)              # the check ran before the first delete

    def test_no_password_reaches_the_programs_the_driver_starts(self):
        """A child process environment is visible in the process list of some systems."""
        with mock.patch.dict(os.environ, {"CH_PASSWORD": "a", "CH_PASSWORD_FILE": "b", "CH_DELETE_PASSWORD": "c",
                                          "CH_DELETE_PASSWORD_FILE": "d", "CH_DELETE_USER": "u"}):
            env = ch_access.environment_without_secrets()
        for name in ("CH_PASSWORD", "CH_PASSWORD_FILE", "CH_DELETE_PASSWORD", "CH_DELETE_PASSWORD_FILE"):
            self.assertNotIn(name, env)
        self.assertEqual(env["CH_DELETE_USER"], "u")

    def test_a_replace_in_one_run_prints_no_row_value_and_no_password(self):
        """The whole replace output is counts and names only."""
        self.seed_window()
        message, out, err = self.delete()
        self.assertIsNone(message, out)
        self.assert_nothing_leaked(out, err)


if __name__ == "__main__":
    unittest.main()
