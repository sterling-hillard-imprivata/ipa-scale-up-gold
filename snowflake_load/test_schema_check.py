#!/usr/bin/env python3
"""Tests for the driver's schema check: the server's columns against bronze_schema.json, before anything is
converted or inserted. Fixtures are fabricated; ClickHouse is a throwaway local container (plain HTTP).
Nothing reads a real extract or contacts a real host.

    python3 -m unittest test_schema_check

Needs docker (or podman as `docker`) and the clickhouse-with-goose image; skipped without them.
"""

import contextlib
import io
import os
import tempfile
import unittest
from unittest import mock

import dump_bronze_schema
import load_snowflake_extract as driver
import ch_access
import local_clickhouse
from test_convert_snowflake_extract import exclude_unfixtured_sources, write_fixture_extracts
from test_load_snowflake_extract import (
    EXPECTED, PASSWORD, TABLES, USER, ChildOutput, show_child_output_when_the_conversion_failed,
    silenced_child_programs,
)

TARGETS = len(EXPECTED)           # the tables the fixtures fill: what a run checks


@unittest.skipUnless(local_clickhouse.container_runtime_available(),
                     "needs docker (or podman as docker) and the clickhouse-with-goose image")
class TestSchemaCheck(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.ch = local_clickhouse.LocalClickHouse()
        cls.ch.__enter__()
        try:
            cls.ch.apply_migrations(local_clickhouse.BRONZE_MIGRATIONS)
            # The same limited user as the driver tests: INSERT and SELECT on the tables, nothing else.
            cls.ch.exec_sql(f"CREATE USER {USER} IDENTIFIED WITH sha256_password BY '{PASSWORD}';\n" +
                            "".join(f"GRANT INSERT, SELECT ON patient_secure.{t} TO {USER};\n" for t in TABLES))
        except BaseException:
            cls.ch.__exit__(None, None, None)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.ch.__exit__(None, None, None)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.input_dir = os.path.join(self._tmp.name, "in")
        self.work_dir = os.path.join(self._tmp.name, "work")
        os.makedirs(self.input_dir)
        write_fixture_extracts(self.input_dir)
        self.env = {"CH_HOST": "127.0.0.1", "CH_USER": USER, "CH_PASSWORD": PASSWORD}
        self.child_output = ChildOutput()

    def alter(self, table, change, undo):
        """Change a table's columns for one test and put it back afterwards."""
        self.ch.query(f"ALTER TABLE patient_secure.{table} {change}")
        self.addCleanup(self.ch.query, f"ALTER TABLE patient_secure.{table} {undo}")

    def drop_column(self, table, name):
        """Drop a column for one test and add it back in its old position, so the table is as it was."""
        names = [c["name"] for c in ch_access._read_schema_file()[table]]
        index = names.index(name)
        types = {c["name"]: c["type"] for c in ch_access._read_schema_file()[table]}
        where = f"AFTER {names[index - 1]}" if index else "FIRST"
        self.alter(table, f"DROP COLUMN {name}", f"ADD COLUMN {name} {types[name]} {where}")

    def rows_everywhere(self):
        return sum(int(self.ch.query(f"SELECT count() FROM patient_secure.{t}").strip()) for t in TABLES)

    def run_driver(self, *args, env=None, also_convert=()):
        """also_convert: sources that have no fixture file but must still be selected (the schema check runs
        before any file is read, so the file is not needed)."""
        argv = ["--input-dir", self.input_dir, "--work-dir", self.work_dir, "--port", str(self.ch.port),
                "--no-secure", "--exclude", *[s for s in exclude_unfixtured_sources() if s not in also_convert],
                *args]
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

    def assert_refused_before_anything_happened(self, message, *flags):
        """The run stopped with the schema message, converted nothing (the work directory does not exist and
        the converter printed nothing) and inserted nothing."""
        self.assertIn("do not match bronze_schema.json", message)
        self.assertFalse(os.path.exists(self.work_dir))
        self.assertEqual(self.child_output.text, "")
        self.assertEqual(self.rows_everywhere(), 0)

    def test_a_host_built_from_the_migrations_passes_with_one_progress_line(self):
        message, out, err = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn(f"schema check: {TARGETS} tables match bronze_schema.json", out)
        self.assertEqual(err, "")

    def test_the_check_runs_before_the_conversion(self):
        message, out, _ = self.run_driver("--dry-run")
        self.assertLess(out.index("schema check:"), out.index("rows to load"))

    def test_the_schema_file_is_what_the_dump_script_produces(self):
        """The driver and dump_bronze_schema.py read the columns with the same statement, so a checkout's
        bronze_schema.json must equal what a host built from its migrations reports."""
        for table in EXPECTED:
            text = self.ch.query(dump_bronze_schema.columns_sql("patient_secure", table))
            self.assertEqual(dump_bronze_schema.parse_columns(text), ch_access._read_schema_file()[table])

    def test_a_missing_column_is_refused_before_any_conversion_or_insert(self):
        self.drop_column("activity_events", "metadata_workflowId")
        message, out, err = self.run_driver("--yes")
        self.assert_refused_before_anything_happened(message)
        self.assertIn("patient_secure.activity_events (1 column(s)): metadata_workflowId: server missing, file String",
                      message)
        self.assertIn("apply the migrations of this repository's checkout", message)
        self.assertIn("dump_bronze_schema.py", message)
        self.assertNotIn("schema check:", out)

    def test_a_changed_type_is_refused_with_both_types(self):
        self.alter("locations", "MODIFY COLUMN external_id Nullable(UInt32)", "MODIFY COLUMN external_id Nullable(String)")
        message, _, _ = self.run_driver("--yes")
        self.assert_refused_before_anything_happened(message)
        self.assertIn("patient_secure.locations (1 column(s)): external_id: server Nullable(UInt32), file Nullable(String)", message)

    def test_at_most_ten_columns_are_listed_and_the_rest_counted(self):
        # the last twelve columns: none of them is in the sorting key, so ClickHouse lets them go
        dropped = [c["name"] for c in ch_access._read_schema_file()["photo_events"]][-12:]
        for name in reversed(dropped):
            self.drop_column("photo_events", name)
        message, _, _ = self.run_driver("--yes", "--dry-run", also_convert=["face_biometric_photos"])
        self.assertIn("patient_secure.photo_events (12 column(s))", message)
        self.assertIn("; and 2 more", message)
        self.assertEqual(message.count("server missing"), 10)

    def test_an_extra_server_column_warns_and_the_run_continues(self):
        self.alter("activity_events", "ADD COLUMN newer_one String", "DROP COLUMN newer_one")
        message, out, err = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn("WARNING: patient_secure.activity_events has 1 column(s) bronze_schema.json does not know "
                      "(newer_one)", err)
        self.assertEqual(err.count("\n"), 1)
        self.assertIn("schema check:", out)

    def test_only_five_unknown_column_names_are_shown(self):
        for n in range(7):
            self.alter("activity_events", f"ADD COLUMN extra_{n} String", f"DROP COLUMN extra_{n}")
        _, _, err = self.run_driver("--dry-run")
        self.assertIn("has 7 column(s)", err)
        self.assertEqual(sum(f"extra_{n}" in err for n in range(7)), 5)

    def test_dry_run_runs_the_check(self):
        self.drop_column("activity_events", "metadata_workflowId")
        message, _, _ = self.run_driver("--dry-run")
        self.assert_refused_before_anything_happened(message)

    def test_every_overlap_mode_runs_the_check_before_converting(self):
        self.drop_column("activity_events", "metadata_workflowId")
        window = ["--from", "2025-03-04 05:00:00", "--until", "2025-03-04 06:00:00"]
        for mode in (["--overlap", "skip"], ["--overlap", "replace", *window], window,
                     ["--overlap", "skip", "--dry-run"]):
            with self.subTest(mode=mode):
                message, _, _ = self.run_driver(*mode)
                self.assert_refused_before_anything_happened(message)

    def test_a_user_who_cannot_see_the_columns_is_told_which_privilege_to_ask_for(self):
        """system.columns lists only tables the user may access, so a user the preflight let through but who
        cannot see columns gets an empty answer; it must become a privilege message, not a mismatch."""
        real = driver.load_clickhouse.Connection.query

        def hide_the_columns(conn, sql, database=None):
            return "" if "system.columns" in sql else real(conn, sql, database)

        with mock.patch.object(driver.load_clickhouse.Connection, "query", hide_the_columns):
            message, _, _ = self.run_driver("--dry-run")
        self.assertIn(f"user {USER} cannot read the columns of patient_secure.locations", message)
        self.assertIn("SHOW COLUMNS", message)
        self.assertFalse(os.path.exists(self.work_dir))

    def test_a_user_with_only_insert_and_select_can_run_the_check(self):
        message, out, _ = self.run_driver("--dry-run")
        self.assertIsNone(message, out)
        self.assertIn(f"as {USER}", out)
        self.assertIn("schema check:", out)

    def test_the_messages_hold_no_value_and_no_secret(self):
        self.drop_column("activity_events", "metadata_workflowId")
        message, out, err = self.run_driver("--yes")
        text = "\n".join([message, out, err, self.child_output.text])
        for secret in (PASSWORD, "tenant-alpha", "tenant-beta"):
            self.assertNotIn(secret, text)


if __name__ == "__main__":
    unittest.main()
