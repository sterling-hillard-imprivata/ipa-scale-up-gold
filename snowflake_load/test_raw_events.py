"""Loading landing_events.csv into patient_secure.raw_events through load_snowflake_extract.py --tables raw_events."""
import contextlib
import io
import os
import shutil
import tempfile
import unittest
from unittest import mock

import load_snowflake_extract as drv

HEADER = "kafka_topic,kafka_partition,kafka_offset,kafka_timestamp,raw\n"
ROWS = ('t-a,0,1,2026-05-13 10:08:40.600,"{""data_0"":{},""metadata"":{}}"\n'
        't-a,0,2,2026-05-13 10:08:41.600,"{""data_0"":{},""metadata"":{}}"\n'
        't-b,1,7,2026-05-13 10:08:42.600,"{""data_0"":{},""metadata"":{}}"\n')
ENV = {"CH_HOST": "ch.example.com", "CH_USER": "loader", "CH_PASSWORD": "not-a-real-password"}
COLUMNS = "kafka_topic kafka_partition kafka_offset kafka_timestamp ingest_ts raw"


class Server:
    """Stands in for the ClickHouse connection: the first per-topic count query answers `before`, later ones `after`."""
    def __init__(self, columns=COLUMNS, before=None, after=None):
        self.columns, self.before = columns, before or {}
        self.after = {"t-a": 2, "t-b": 1} if after is None else after
        self.counted = 0
        self.host, self.port = "ch.example.com", 8443

    def query(self, sql, database=None):
        if "system.columns" in sql:
            return "\n".join(self.columns.split()) + "\n"
        if "kafka_topic, count()" in sql:
            self.assert_final = "FINAL" in sql
            counts = self.before if self.counted == 0 else self.after
            self.counted += 1
            return "".join(f"{t}\t{n}\n" for t, n in counts.items())
        return ""


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="raw-events-test-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.write(HEADER + ROWS)

    def write(self, text, name="landing_events.csv"):
        with open(os.path.join(self.tmp, name), "w", encoding="utf-8", newline="") as f:
            f.write(text)

    def run_main(self, *argv, server=None, loader_rc=0, tables=("raw_events",)):
        server = server or Server()
        out = io.StringIO()
        result = mock.Mock(returncode=loader_rc, stdout="  loaded\n", stderr="")
        with mock.patch.object(drv.load_clickhouse, "Connection", return_value=server), \
                mock.patch.object(drv, "_run_loader", return_value=result) as loader, \
                contextlib.redirect_stdout(out):
            try:
                drv.main(["--input-dir", self.tmp, *(["--tables", *tables] if tables else []), *argv], env=ENV)
                code = 0
            except SystemExit as e:
                code = str(e.code)
        return code, out.getvalue(), loader


class TestReadFile(Base):
    def test_counts_rows_per_topic(self):
        self.assertEqual(drv.read_raw_events_file(os.path.join(self.tmp, "landing_events.csv")),
                         ({"t-a": 2, "t-b": 1}, 3))

    def test_a_repeated_message_counts_once(self):
        self.write(HEADER + ROWS + ROWS.splitlines(True)[0])
        self.assertEqual(drv.read_raw_events_file(os.path.join(self.tmp, "landing_events.csv")),
                         ({"t-a": 2, "t-b": 1}, 4))
        code, _, _ = self.run_main("--yes")
        self.assertEqual(code, 0)

    def test_wrong_header_and_short_rows_are_refused(self):
        path = os.path.join(self.tmp, "landing_events.csv")
        self.write("a,b\n1,2\n")
        with self.assertRaisesRegex(drv.DriverError, "wrong header"):
            drv.read_raw_events_file(path)
        self.write(HEADER + "t-a,0,1\n")
        with self.assertRaisesRegex(drv.DriverError, "line 2"):
            drv.read_raw_events_file(path)

    def test_a_field_over_the_csv_default_limit_is_read(self):
        self.write(HEADER + "t-a,0,1,2026-05-13 10:08:40.600," + "x" * 200_000 + "\n")
        self.assertEqual(drv.read_raw_events_file(os.path.join(self.tmp, "landing_events.csv"))[1], 1)


class TestRun(Base):
    def test_dry_run_sends_nothing_but_lets_the_loader_parse_the_file(self):
        code, out, loader = self.run_main("--dry-run")
        self.assertEqual(code, 0)
        self.assertIn("t-a: 2 messages in the file, 0 already in the table", out)
        self.assertIn("Nothing was sent", out)
        self.assertTrue(loader.call_args.kwargs["dry_run"])

    def test_needs_yes(self):
        code, _, loader = self.run_main()
        self.assertIn("--yes", code)
        loader.assert_not_called()

    def test_load_and_verify(self):
        code, out, loader = self.run_main("--yes")
        self.assertEqual(code, 0)
        loader.assert_called_once()
        self.assertEqual(loader.call_args.args[2], "raw_events")
        self.assertIn("every topic holds the messages of the file", out)
        self.assertIn("raw_events", out.split("final report")[1])

    def test_a_missing_table_column_or_no_visible_columns_is_refused(self):
        code, _, loader = self.run_main("--yes", server=Server(columns="kafka_topic raw"))
        self.assertIn("lacks the column", code)
        code, _, _ = self.run_main("--yes", server=Server(columns=""))
        self.assertIn("SHOW COLUMNS", code)
        loader.assert_not_called()

    def test_existing_rows_need_allow_nonempty(self):
        code, _, loader = self.run_main("--yes", server=Server(before={"t-a": 2}))
        self.assertIn("--allow-nonempty", code)
        loader.assert_not_called()
        code, _, _ = self.run_main("--yes", "--allow-nonempty", server=Server(before={"t-a": 2}))
        self.assertEqual(code, 0)

    def test_a_short_topic_after_the_load_fails(self):
        code, _, _ = self.run_main("--yes", server=Server(after={"t-a": 1, "t-b": 1}))
        self.assertIn("t-a: the file has 2 messages", code)

    def test_extra_rows_fail_in_an_empty_topic_but_not_in_a_loaded_one(self):
        code, _, _ = self.run_main("--yes", server=Server(after={"t-a": 3, "t-b": 1}))
        self.assertIn("t-a:", code)
        code, _, _ = self.run_main("--yes", "--allow-nonempty",
                                   server=Server(before={"t-a": 1}, after={"t-a": 3, "t-b": 1}))
        self.assertEqual(code, 0)

    def test_a_failed_loader_is_an_error_that_says_a_rerun_is_safe(self):
        code, _, _ = self.run_main("--yes", loader_rc=1)
        self.assertIn("failed partway", code)
        self.assertIn("Rerunning is safe", code)

    def test_a_sample_directory_is_refused_unless_allowed(self):
        self.write("sample", "SAMPLE.txt")
        code, _, loader = self.run_main("--yes")
        self.assertIn("sample", code)
        loader.assert_not_called()
        code, _, _ = self.run_main("--yes", "--allow-sample")
        self.assertEqual(code, 0)

    def test_it_cannot_be_loaded_with_the_overlap_or_window_options(self):
        for option in (["--overlap", "skip"], ["--from", "2026-01-01 00:00:00"], ["--until", "2026-01-01 00:00:00"]):
            code, _, loader = self.run_main("--yes", *option)
            self.assertIn("no event time", code, option)
            loader.assert_not_called()

    def test_the_work_file_is_gzip_named_for_the_loader_and_removed(self):
        seen = {}

        def fake_loader(settings, work_dir, table, dry_run):
            seen.update(files=os.listdir(work_dir), dir=work_dir)
            return mock.Mock(returncode=0, stdout="", stderr="")
        with mock.patch.object(drv.load_clickhouse, "Connection", return_value=Server()), \
                mock.patch.object(drv, "_run_loader", side_effect=fake_loader), \
                contextlib.redirect_stdout(io.StringIO()):
            drv.main(["--input-dir", self.tmp, "--tables", "raw_events", "--yes"], env=ENV)
        self.assertEqual(seen["files"], ["raw_events__landing.csv.gz"])
        self.assertFalse(os.path.exists(seen["dir"]))

    def test_with_converted_tables_raw_events_is_checked_first_and_loaded_last(self):
        order = []

        def fake_plain(args, settings, conn):
            order.append(("plain", list(args.tables)))
            return [("patient_audit_events", 5, 1.0)], "/work"
        with mock.patch.object(drv, "run_plain", side_effect=fake_plain):
            code, out, loader = self.run_main("--yes", tables=("patient_audit_events", "raw_events"))
        self.assertEqual(code, 0)
        self.assertEqual(order, [("plain", ["patient_audit_events"])])        # raw_events is not a converted table
        self.assertLess(out.index("landing_events.csv: 3 rows"), out.index("final report"))
        report = out.split("final report")[1]
        self.assertLess(report.index("patient_audit_events"), report.index("raw_events"))
        self.assertIn("[2/2] raw_events", out)

    def test_with_converted_tables_a_bad_raw_file_stops_before_the_conversion(self):
        self.write("a,b\n1,2\n")
        with mock.patch.object(drv, "run_plain") as plain:
            code, _, _ = self.run_main("--yes", tables=("patient_audit_events", "raw_events"))
        self.assertIn("wrong header", code)
        plain.assert_not_called()

    def test_a_dry_run_with_converted_tables_also_parses_the_raw_file(self):
        with mock.patch.object(drv, "run_plain", return_value=None):
            code, out, loader = self.run_main("--dry-run", tables=("patient_audit_events", "raw_events"))
        self.assertEqual(code, 0)
        self.assertTrue(loader.call_args.kwargs["dry_run"])
        self.assertIn("the loader parsed 3 rows", out)

    def test_input_dir_is_needed(self):
        with mock.patch.object(drv.load_clickhouse, "Connection", return_value=Server()), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                drv.main(["--tables", "raw_events", "--reuse-converted", "--work-dir", self.tmp], env=ENV)
        self.assertIn("--input-dir is required", str(caught.exception.code))


class TestRawDatabase(Base):
    def test_raw_database_is_queried_and_passed_to_the_loader(self):
        server, queries = Server(), []
        answer = server.query
        server.query = lambda sql, database=None: queries.append(sql) or answer(sql)
        code, out, loader = self.run_main("--yes", "--raw-database", "ipa", server=server)
        self.assertEqual(code, 0)
        self.assertIn("-> ipa.raw_events", out)
        self.assertTrue(any("FROM ipa.raw_events FINAL" in q for q in queries))
        self.assertTrue(any("database = 'ipa'" in q for q in queries))
        settings = loader.call_args.args[0]
        with mock.patch.object(drv.subprocess, "run") as run:
            drv._run_loader(settings, self.tmp, "raw_events", dry_run=True)
            drv._run_loader(settings, self.tmp, "locations", dry_run=True)
        databases = [c.args[0][c.args[0].index("--database") + 1] for c in run.call_args_list]
        self.assertEqual(databases, ["ipa", "patient_secure"])

    def test_an_unsafe_database_name_is_refused(self):
        code, _, loader = self.run_main("--yes", "--raw-database", "ipa; drop")
        self.assertIn("--raw-database", code)
        loader.assert_not_called()


class TestLoadedByDefault(Base):
    """A run without --tables loads raw_events when landing_events.csv is in --input-dir."""
    def plain(self, *argv, remove_file=False, tables=None, **kw):
        seen = {}

        def fake_plain(args, settings, conn):
            seen.update(tables=args.tables, exclude=list(args.exclude))
            return [("patient_audit_events", 5, 1.0)], "/work"
        if remove_file:
            os.unlink(os.path.join(self.tmp, "landing_events.csv"))
        with mock.patch.object(drv, "run_plain", side_effect=fake_plain):
            code, out, loader = self.run_main(*argv, tables=tables, **kw)
        return code, out, loader, seen

    def test_it_loads_after_the_converted_tables(self):
        code, out, loader, seen = self.plain("--yes")
        self.assertEqual(code, 0)
        self.assertFalse(seen["tables"])                      # every converted table, as before
        self.assertIn("[2/2] raw_events", out)
        loader.assert_called_once()

    def test_exclude_landing_events_or_raw_events_leaves_it_out_and_hides_the_name_from_the_converter(self):
        for name in ("landing_events", "raw_events"):
            code, out, loader, seen = self.plain("--yes", "--exclude", name)
            self.assertEqual(code, 0)
            self.assertEqual(seen["exclude"], [])
            loader.assert_not_called()
            self.assertNotIn("landing_events.csv:", out)

    def test_other_excludes_still_reach_the_converter(self):
        _, _, _, seen = self.plain("--yes", "--exclude", "locations", "landing_events")
        self.assertEqual(seen["exclude"], ["locations"])

    def test_without_the_file_nothing_changes(self):
        code, _, loader, _ = self.plain("--yes", remove_file=True)
        self.assertEqual(code, 0)
        loader.assert_not_called()

    def test_naming_other_tables_loads_only_those(self):
        code, _, loader, seen = self.plain("--yes", tables=("patient_audit_events",))
        self.assertEqual(code, 0)
        loader.assert_not_called()

    def test_a_window_leaves_it_out_with_a_note(self):
        with mock.patch.object(drv, "run_windowed", return_value=([("patient_audit_events", 5, 1.0)], "/work")):
            code, out, loader = self.run_main("--yes", "--from", "2026-01-01 00:00:00", "--until",
                                              "2026-01-02 00:00:00", tables=None)
        self.assertEqual(code, 0)
        self.assertIn("is not loaded", out)
        loader.assert_not_called()

    def test_a_sample_directory_leaves_it_out_with_a_note(self):
        self.write("sample", "SAMPLE.txt")
        code, out, loader, _ = self.plain("--yes")
        self.assertEqual(code, 0)
        self.assertIn("holds a sample", out)
        loader.assert_not_called()

    def test_naming_it_and_excluding_it_is_an_error(self):
        code, _, _ = self.run_main("--yes", "--exclude", "landing_events")
        self.assertIn("both in --tables and in --exclude", code)



if __name__ == "__main__":
    unittest.main()
