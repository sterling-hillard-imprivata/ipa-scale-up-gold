#!/usr/bin/env python3
"""Tests for load_clickhouse.py, the HTTPS loader shared by the synthetic-data and Snowflake-load
features. They run against local HTTP servers started by the tests; no real host is contacted.

    python3 -m unittest discover
"""

import csv
import gzip
import http.server
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse

import load_clickhouse

HERE = os.path.dirname(os.path.abspath(__file__))


def _insert(n_rows, tag):
    rows = ",\n".join(f"    ('{tag}{i}')" for i in range(n_rows))
    return f"INSERT INTO t (c)\nVALUES\n{rows};\n\n"


class _Recorder(http.server.BaseHTTPRequestHandler):
    bodies = []

    def do_POST(self):
        length = int(self.headers["Content-Length"])
        type(self).bodies.append(self.rfile.read(length).decode())
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


class TestLoaderRequests(unittest.TestCase):
    def serve(self, handler):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    def sql_file(self, inserts):
        tmp = tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False)
        self.addCleanup(os.unlink, tmp.name)
        tmp.write("".join(inserts))
        tmp.close()
        return tmp.name

    def test_csv_chunks_of_a_partitioned_table_stay_under_the_partition_limit(self):
        # locations is PARTITION BY tenant_id; one INSERT over 100 tenants is rejected (TOO_MANY_PARTS)
        class Raw(http.server.BaseHTTPRequestHandler):
            bodies = []

            def do_POST(self):
                type(self).bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        Raw.bodies = []
        port = self.serve(Raw)
        tmp = tempfile.NamedTemporaryFile(suffix=".csv.gz", delete=False)
        self.addCleanup(os.unlink, tmp.name)
        tmp.close()
        with gzip.open(tmp.name, "wt", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["tenant_id", "id", "name"])
            for t in range(250):
                for j in range(2):
                    w.writerow([f"tenant-{t:03d}", f"loc-{t}-{j}", "n"])
        conn = load_clickhouse.Connection("127.0.0.1", port, "u", "p", False, timeout=5)
        rows, _ = load_clickhouse._load_csv_file(tmp.name, "locations", 50_000, conn, "d", False)
        self.assertEqual(rows, 500)
        self.assertEqual(len(Raw.bodies), 3)
        per_request = []
        for body in Raw.bodies:
            lines = gzip.decompress(body).decode().strip().splitlines()[1:]
            per_request.append({line.split(",")[0] for line in lines})
        self.assertTrue(all(len(tenants) <= 100 for tenants in per_request), [len(t) for t in per_request])
        self.assertEqual(sum(len(t) for t in per_request), 250)   # no tenant split across two requests

    def test_csv_inserts_send_the_setting_that_keeps_surrounding_spaces_and_sql_inserts_do_not(self):
        class Paths(http.server.BaseHTTPRequestHandler):
            seen = []

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                type(self).seen.append(urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        Paths.seen = []
        conn = load_clickhouse.Connection("127.0.0.1", self.serve(Paths), "u", "p", False, timeout=5)
        csv_file = tempfile.NamedTemporaryFile(suffix=".csv.gz", delete=False)
        self.addCleanup(os.unlink, csv_file.name)
        csv_file.close()
        with gzip.open(csv_file.name, "wt", encoding="utf-8", newline="") as f:
            csv.writer(f).writerows([["tenant_id", "id"], ["t", " padded "]])
        load_clickhouse._load_csv_file(csv_file.name, "locations", 50_000, conn, "d", False)
        self.assertEqual(Paths.seen[0]["input_format_csv_trim_whitespaces"], ["0"])
        self.assertIn("FORMAT CSVWithNames", Paths.seen[0]["query"][0])
        Paths.seen = []
        load_clickhouse.load_file(self.sql_file([_insert(1, "a")]), 1, conn, "d", False)
        self.assertNotIn("input_format_csv_trim_whitespaces", Paths.seen[0])

    def test_a_csv_field_larger_than_the_csv_default_limit_loads(self):
        class Quiet(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        conn = load_clickhouse.Connection("127.0.0.1", self.serve(Quiet), "u", "p", False, timeout=5)
        csv_file = tempfile.NamedTemporaryFile(suffix=".csv.gz", delete=False)
        self.addCleanup(os.unlink, csv_file.name)
        csv_file.close()
        with gzip.open(csv_file.name, "wt", encoding="utf-8", newline="") as f:
            csv.writer(f).writerows([["kafka_topic", "raw"], ["t", "x" * 200_000]])   # default limit is 131072
        rows, _ = load_clickhouse._load_csv_file(csv_file.name, "raw_events", 50_000, conn, "d", False)
        self.assertEqual(rows, 1)

    def test_a_server_that_never_answers_ends_in_an_error_not_a_hang(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        conn = load_clickhouse.Connection("127.0.0.1", listener.getsockname()[1], "u", "p", False, timeout=1)
        with self.assertRaisesRegex(RuntimeError, "no answer from 127.0.0.1 within 1s"):
            conn.post("database=d", b"INSERT INTO t VALUES (1)")

    def test_a_refused_connection_is_an_error(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        listener.close()
        conn = load_clickhouse.Connection("127.0.0.1", port, "u", "p", False, timeout=2)
        with self.assertRaisesRegex(RuntimeError, "connection to 127.0.0.1 failed"):
            conn.post("database=d", b"x")

    def test_skip_inserts_sends_only_the_rest_and_counts_real_rows(self):
        _Recorder.bodies = []
        port = self.serve(_Recorder)
        path = self.sql_file([_insert(3, "a"), _insert(2, "b"), _insert(4, "c")])
        conn = load_clickhouse.Connection("127.0.0.1", port, "u", "p", False, timeout=5)
        sent, _ = load_clickhouse.load_file(path, 1, conn, "d", False, skip_inserts=1)
        self.assertEqual(sent, 2)
        self.assertEqual(len(_Recorder.bodies), 2)
        self.assertTrue(_Recorder.bodies[0].count("'b") == 2 and _Recorder.bodies[1].count("'c") == 4)
        self.assertFalse(any("'a" in b for b in _Recorder.bodies))

    def test_a_failed_request_names_the_insert_to_resume_from(self):
        class FailThird(_Recorder):
            seen = 0

            def do_POST(self):
                type(self).seen += 1
                if type(self).seen == 3:
                    self.send_response(500)
                    body = b"Code: 999. boom"
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    super().do_POST()

        port = self.serve(FailThird)
        path = self.sql_file([_insert(1, "a")] * 5)
        conn = load_clickhouse.Connection("127.0.0.1", port, "u", "p", False, timeout=5)
        with self.assertRaises(RuntimeError) as ctx:
            load_clickhouse.load_file(path, 1, conn, "d", False)
        message = str(ctx.exception)
        self.assertIn("2 INSERTs of this file were sent", message)
        self.assertIn("--skip-inserts 2", message)
        self.assertIn("boom", message)

    def test_skip_inserts_needs_exactly_one_table(self):
        out = subprocess.run([sys.executable, os.path.join(HERE, "load_clickhouse.py"), "--host", "h",
                              "--skip-inserts", "5", "--dry-run"], capture_output=True, text=True)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("--skip-inserts needs --tables with exactly one table", out.stderr)

    def test_the_default_is_one_insert_per_request(self):
        parser = load_clickhouse._build_parser()
        self.assertEqual(parser.parse_args(["--host", "h"]).batch_inserts, 1)


if __name__ == "__main__":
    unittest.main()
