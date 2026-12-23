import contextlib
import io
import os
import shutil
import tempfile
import unittest
from unittest import mock

import load_raw_events as raw

HEADER = "kafka_topic,kafka_partition,kafka_offset,kafka_timestamp,raw\n"
ROWS = ('t-a,0,1,2026-05-13 10:08:40.600,"{""data_0"":{},""metadata"":{}}"\n'
        't-a,0,2,2026-05-13 10:08:41.600,"{""data_0"":{},""metadata"":{}}"\n'
        't-b,1,7,2026-05-13 10:08:42.600,"{""data_0"":{},""metadata"":{}}"\n')
ENV = {"CH_HOST": "ch.example.com", "CH_USER": "loader", "CH_PASSWORD": "not-a-real-password"}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="raw-events-test-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.write(HEADER + ROWS)

    def write(self, text, name="landing_events.csv"):
        with open(os.path.join(self.tmp, name), "w", encoding="utf-8", newline="") as f:
            f.write(text)

    def run_main(self, *argv, server=None, loader_rc=0):
        server = server or Server()
        out = io.StringIO()
        result = mock.Mock(returncode=loader_rc, stdout="  loaded\n", stderr="")
        with mock.patch.object(raw.driver.load_clickhouse, "Connection", return_value=server), \
                mock.patch.object(raw.driver, "_run_loader", return_value=result) as loader, \
                contextlib.redirect_stdout(out):
            try:
                raw.main(["--input-dir", self.tmp, *argv], env=ENV)
                code = 0
            except SystemExit as e:
                code = str(e.code)
        return code, out.getvalue(), loader


class Server:
    """count queries: first answers `before`, later ones `after`."""
    def __init__(self, columns="kafka_topic kafka_partition kafka_offset kafka_timestamp ingest_ts raw",
                 before=None, after=None):
        self.columns, self.before, self.after = columns, before or {}, after if after is not None else {"t-a": 2, "t-b": 1}
        self.counted = 0

    def query(self, sql, database=None):
        if "system.columns" in sql:
            return "\n".join(self.columns.split()) + "\n"
        counts = self.before if self.counted == 0 else self.after
        self.counted += 1
        assert "FINAL" in sql
        return "".join(f"{t}\t{n}\n" for t, n in counts.items())


class TestReadFile(Base):
    def test_counts_rows_per_topic(self):
        per_topic, total = raw.read_file(os.path.join(self.tmp, "landing_events.csv"))
        self.assertEqual((dict(per_topic), total), ({"t-a": 2, "t-b": 1}, 3))

    def test_wrong_header_and_short_rows_are_refused(self):
        self.write("a,b\n1,2\n")
        with self.assertRaisesRegex(raw.DriverError, "wrong header"):
            raw.read_file(os.path.join(self.tmp, "landing_events.csv"))
        self.write(HEADER + "t-a,0,1\n")
        with self.assertRaisesRegex(raw.DriverError, "line 2"):
            raw.read_file(os.path.join(self.tmp, "landing_events.csv"))


class TestRun(Base):
    def test_dry_run_sends_nothing(self):
        code, out, loader = self.run_main("--dry-run")
        self.assertEqual(code, 0)
        self.assertIn("t-a: 2 rows in the file, 0 already in the table", out)
        self.assertIn("nothing was sent", out)
        loader.assert_not_called()

    def test_needs_yes(self):
        code, _, loader = self.run_main()
        self.assertIn("--yes", code)
        loader.assert_not_called()

    def test_load_and_verify(self):
        code, out, loader = self.run_main("--yes")
        self.assertEqual(code, 0)
        loader.assert_called_once()
        self.assertEqual(loader.call_args.args[2], "raw_events")
        self.assertIn("verified", out)

    def test_a_missing_table_column_is_refused(self):
        code, _, loader = self.run_main("--yes", server=Server(columns="kafka_topic raw"))
        self.assertIn("lacks the column", code)
        loader.assert_not_called()

    def test_a_table_without_visible_columns_is_refused(self):
        code, _, _ = self.run_main("--yes", server=Server(columns=""))
        self.assertIn("SHOW COLUMNS", code)

    def test_existing_rows_need_allow_nonempty(self):
        code, _, loader = self.run_main("--yes", server=Server(before={"t-a": 2}))
        self.assertIn("--allow-nonempty", code)
        loader.assert_not_called()
        code, _, loader = self.run_main("--yes", "--allow-nonempty", server=Server(before={"t-a": 2}))
        self.assertEqual(code, 0)

    def test_short_table_after_load_fails(self):
        code, _, _ = self.run_main("--yes", server=Server(after={"t-a": 1, "t-b": 1}))
        self.assertIn("t-a: the file has 2 rows", code)

    def test_extra_rows_in_an_empty_topic_fail_but_not_in_a_loaded_one(self):
        code, _, _ = self.run_main("--yes", server=Server(after={"t-a": 3, "t-b": 1}))
        self.assertIn("t-a:", code)
        code, _, _ = self.run_main("--yes", "--allow-nonempty", server=Server(before={"t-a": 1}, after={"t-a": 3, "t-b": 1}))
        self.assertEqual(code, 0)

    def test_a_failed_loader_is_an_error_and_says_rerun_is_safe(self):
        code, _, _ = self.run_main("--yes", loader_rc=1)
        self.assertIn("failed partway", code)
        self.assertIn("safe", code)

    def test_a_sample_directory_is_refused(self):
        self.write("sample", "SAMPLE.txt")
        code, _, loader = self.run_main("--yes")
        self.assertIn("sample", code)
        loader.assert_not_called()

    def test_the_work_file_is_gzip_named_for_the_loader_and_removed(self):
        seen = {}

        def fake_loader(settings, work_dir, table, dry_run):
            seen["files"] = os.listdir(work_dir)
            seen["dir"] = work_dir
            return mock.Mock(returncode=0, stdout="", stderr="")
        out = io.StringIO()
        with mock.patch.object(raw.driver.load_clickhouse, "Connection", return_value=Server()), \
                mock.patch.object(raw.driver, "_run_loader", side_effect=fake_loader), contextlib.redirect_stdout(out):
            raw.main(["--input-dir", self.tmp, "--yes"], env=ENV)
        self.assertEqual(seen["files"], ["raw_events__landing.csv.gz"])
        self.assertFalse(os.path.exists(seen["dir"]))


if __name__ == "__main__":
    unittest.main()
