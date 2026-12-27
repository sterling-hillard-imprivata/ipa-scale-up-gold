#!/usr/bin/env python3
"""Tests for export_snowflake_extracts.py. Every fixture is fabricated; nothing here touches Snowflake.

    python3 -m unittest test_export_snowflake_extracts

A stub `snow` executable is placed first on PATH. It records its argv, and prints a fabricated CSV (with
embedded newlines and quotes), a count, or fails, as the STUB_* variables ask.
"""

import contextlib
import csv
import io
import json
import os
import shutil
import stat
import sys
import tempfile
import unittest
from unittest import mock

import convert_snowflake_extract as conv
import export_snowflake_extracts as exp

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
MAPPING = os.path.join(HERE, "snowflake_extract_mapping.json")
SECRET = "FAKE-PATIENT-VALUE-77"

STUB = f'''#!{sys.executable}
import csv, json, os, sys
argv = sys.argv[1:]
with open(os.environ["STUB_LOG"], "a") as log:
    log.write(json.dumps(argv) + "\\n")
query = argv[argv.index("-q") + 1]
mapping = json.load(open(os.environ["STUB_MAPPING"]))
SECRET = "{SECRET}"
def listed(name):
    return [t for t in os.environ.get(name, "").split(",") if t]
if os.environ.get("STUB_BANNER"):
    print("Opening in existing browser session.")
table = query.split(" from ")[1].split(" ")[0].split(".")[-1]
rows = int(os.environ.get("STUB_ROWS", "3"))
if query.startswith("select count(*)"):
    if table in listed("STUB_COUNT_FAIL"):
        sys.stderr.write("count failed\\n"); sys.exit(1)
    print("COUNT(*)"); print(rows + int(os.environ.get("STUB_COUNT_DELTA", "0"))); sys.exit(0)
if table in listed("STUB_FAIL"):
    print("partial," + SECRET); sys.stderr.write(os.environ.get("STUB_STDERR", "ERROR 001: no access to " + table) + "\\n")
    sys.exit(1)
if table in listed("STUB_EMPTY"):
    sys.exit(0)
if table == "EVENTS":
    header = list(mapping["landing_events"]["columns"])
elif table == "LOCATIONS":
    header = list(mapping["locations"]["column_sources"].values())
elif table == "ID_PROOFING_INQUIRIES":
    header = ["TENANT_ID", "INQUIRY_ID", "TEMPLATE_TYPE", "VENDOR_ENVIRONMENT", "COMPLETED_AT", "OCCURRED_AT", "STATUS", "VERIFICATIONS"]
else:
    header = list(mapping["metadata_sources"]) + ["PAYLOAD"]
if table in listed("STUB_BADHEADER"):
    header = ["WRONG", "HEADER"]
if argv[argv.index("--format") + 1] == "json":
    print(json.dumps([{{h: f"{{SECRET}}-{{i}}" if j == 0 else 'say "hi"\\nsecond line' for j, h in enumerate(header)}}
                      for i in range(rows)]))
    sys.exit(0)
out = csv.writer(sys.stdout)
out.writerow(header)
for i in range(rows):
    out.writerow([f"{{SECRET}}-{{i}}" if j == 0 else 'say "hi"\\nsecond line' for j in range(len(header))])
'''


def make_stub(directory):
    path = os.path.join(directory, "snow")
    with open(path, "w") as f:
        f.write(STUB)
    os.chmod(path, 0o755)


def mapping():
    with open(MAPPING, encoding="utf-8") as f:
        return json.load(f)


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="export-test-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.bin = os.path.join(self.tmp, "bin")
        os.mkdir(self.bin)
        make_stub(self.bin)
        self.log = os.path.join(self.tmp, "calls.log")
        self.out = os.path.join(self.tmp, "out")
        env = {"PATH": self.bin + os.pathsep + os.environ["PATH"], "STUB_LOG": self.log, "STUB_MAPPING": MAPPING}
        patcher = mock.patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)

    def set_stub(self, **kw):
        os.environ.update({f"STUB_{k.upper()}": str(v) for k, v in kw.items()})
        for k in [k for k in os.environ if k.startswith("STUB_") and k[5:].lower() not in kw
                  and k not in ("STUB_LOG", "STUB_MAPPING")]:
            del os.environ[k]

    def calls(self):
        if not os.path.exists(self.log):
            return []
        with open(self.log) as f:
            return [json.loads(line) for line in f]

    def export_calls(self):
        return [c for c in self.calls() if not c[c.index("-q") + 1].startswith("select count")]

    def run_main(self, *extra, base=True):
        argv = ["--connection", "astra_dev", "--database", "PS_DB_INTEGRATION", "--output-dir", self.out] if base else []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = exp.main(argv + list(extra))
            except SystemExit as e:
                code = e.code
        return code, out.getvalue(), err.getvalue()

    def only(self, *names):
        """--exclude everything but `names` (default-on tables) to keep a test small."""
        keep = set(names)
        drop = [e["source"] for e in mapping()["entries"] if e["default"] and e["source"] not in keep]
        if "locations" not in keep:
            drop.append("locations")
        if "landing_events" not in keep:
            drop.append("landing_events")
        return ["--exclude", *drop] + ([] if "id_proofing_inquiries" in keep else ["--no-idv"])

    def files(self):
        return sorted(os.listdir(self.out)) if os.path.isdir(self.out) else []


class TestCommandLine(Base):
    def test_exact_command_for_an_event_table(self):
        code, _, _ = self.run_main(*self.only("activity_demographic_identifications"))
        self.assertEqual(code, 0)
        self.assertEqual(self.export_calls(), [[
            "sql", "-c", "astra_dev", "--role", "PS_ALL_TENANTS", "--warehouse", "PS_WH_QUERIES", "--format", "csv",
            "-q", "select * from PS_DB_INTEGRATION.BUSINESS.ACTIVITY_DEMOGRAPHIC_IDENTIFICATIONS"]])

    def test_exact_command_for_locations_and_the_count_query(self):
        self.run_main(*self.only("locations"))
        self.assertEqual(self.calls(), [
            ["sql", "-c", "astra_dev", "--role", "PS_ALL_TENANTS", "--warehouse", "PS_WH_QUERIES", "--format", "csv",
             "-q", "select * from PS_DB_INTEGRATION.PS_REFERENCE_DATA.LOCATIONS"],
            ["sql", "-c", "astra_dev", "--role", "PS_ALL_TENANTS", "--warehouse", "PS_WH_QUERIES", "--format", "csv",
             "-q", "select count(*) from PS_DB_INTEGRATION.PS_REFERENCE_DATA.LOCATIONS"]])

    def test_role_and_warehouse_can_be_changed(self):
        self.run_main("--role", "OTHER_ROLE", "--warehouse", "OTHER_WH", *self.only("locations"))
        first = self.calls()[0]
        self.assertEqual(first[first.index("--role") + 1], "OTHER_ROLE")
        self.assertEqual(first[first.index("--warehouse") + 1], "OTHER_WH")

    def test_file_name_is_the_lower_case_table_name_with_underscores(self):
        self.run_main(*self.only("activity_demographic_identifications", "locations"))
        self.assertEqual(self.files(), ["activity_demographic_identifications.csv", "locations.csv"])

    def test_connection_and_database_are_required_and_echoed_back(self):
        for argv in (["--database", "D", "--output-dir", self.out], ["--connection", "c", "--output-dir", self.out]):
            code, _, err = self.run_main(*argv, base=False)
            self.assertEqual(code, 2)
            self.assertIn("required", err)
        self.assertEqual(self.calls(), [])
        _, out, _ = self.run_main(*self.only("locations"))
        self.assertIn("connection: astra_dev", out)
        self.assertIn("database: PS_DB_INTEGRATION", out)


class TestTableList(Base):
    def test_default_list_is_the_converters_default_on_list(self):
        m = mapping()
        expected = {e["source"] for e in m["entries"] if e["default"]} | {m["locations"]["source"]}
        self.assertEqual(len(expected), 22)
        jobs = exp.build_jobs(m, [], False)
        self.assertEqual({j.name for j in jobs}, expected | {"landing_events"})
        converted = {e["source"] for k, e in conv.select_tasks(m, [], [], False)}
        self.assertEqual({j.name for j in jobs} - {"landing_events"}, converted)

    def test_landing_events_selects_the_raw_events_columns_for_the_gold_view_topics(self):
        code, _, _ = self.run_main("--until", "2026-11-17 09:00:00", *self.only("landing_events"))
        self.assertEqual(code, 0)
        self.assertEqual(self.files(), ["landing_events.csv"])
        query = self.export_calls()[0][-1]
        self.assertIn(' as "kafka_topic", ', query)
        self.assertIn('to_json(RECORD_CONTENT) as "raw" from PS_DB_INTEGRATION.LANDING.EVENTS where ', query)
        self.assertIn("RECORD_METADATA:topic::string in ('astra-ps-patient-audit-events-v2', ", query)
        self.assertIn(" and RECORD_METADATA:CreateTime::bigint <= 1794906000000", query)   # --until, as Kafka time
        self.assertNotIn("OCCURRED_AT", query)

    def test_landing_events_takes_topics_and_a_start_time(self):
        code, _, _ = self.run_main("--table", "landing_events", "--topics", "t-a", "--from", "2026-11-01 00:00:00")
        self.assertEqual(code, 0)
        for call in self.export_calls():
            self.assertIn("RECORD_METADATA:topic::string in ('t-a') and "
                          "RECORD_METADATA:CreateTime::bigint >= 1793491200000", call[-1])

    def test_topics_and_from_are_refused_for_other_tables_and_unsafe_names(self):
        for argv in (["--topics", "t-a"], ["--from", "2026-11-01 00:00:00"],
                     ["--table", "landing_events", "--topics", "a'b"]):
            code, _, _ = self.run_main(*argv)
            self.assertNotEqual(code, 0, argv)
        self.assertEqual(self.export_calls(), [])

    def test_landing_events_can_be_excluded_and_is_not_in_the_converter_command(self):
        m = mapping()
        names = {j.name for j in exp.build_jobs(m, ["landing_events"], False)}
        self.assertNotIn("landing_events", names)
        jobs = exp.build_jobs(m, [], False)
        cmd = exp.next_step_command(mock.Mock(output_dir="/data/x"), jobs, m)
        self.assertNotIn("landing_events", cmd)

    def test_every_table_has_a_snowflake_schema(self):
        m = mapping()
        for e in m["entries"] + [m["locations"], m["idv"]]:
            self.assertRegex(e["snowflake_schema"], r"^[A-Z_]+$", e["source"])
        self.assertEqual(m["locations"]["snowflake_schema"], "PS_REFERENCE_DATA")
        self.assertEqual({e["snowflake_schema"] for e in m["entries"]}, {"BUSINESS"})

    def test_exclude_and_idv(self):
        m = mapping()
        names = {j.name for j in exp.build_jobs(m, ["patient_audit_reads"], True)}
        self.assertIn("patient_audit_consent_saves", names)
        self.assertIn("id_proofing_inquiries", names)
        self.assertNotIn("patient_audit_reads", names)
        self.assertNotIn("id_proofing_inquiries", {j.name for j in exp.build_jobs(m, [], False)})
        with self.assertRaises(conv.ConversionError):
            exp.build_jobs(m, ["no_such_table"], False)

    def test_include_and_idv_flags_are_gone_and_no_idv_skips_the_inquiries(self):
        for flag in ("--include", "--idv"):
            code, _, _ = self.run_main(flag)
            self.assertEqual(code, 2, flag)
        self.run_main("--no-idv", "--table", "locations", "id_proofing_inquiries")
        self.assertIn("id_proofing_inquiries.csv", self.files())

    def test_consent_saves_warns_about_patient_data_when_exported(self):
        _, _, err = self.run_main(*self.only("patient_audit_consent_saves"))
        self.assertIn("consent saves hold first names", err)
        _, _, err = self.run_main("--exclude", "patient_audit_consent_saves", *self.only("locations")[2:])
        self.assertNotIn("consent saves", err)

    def test_format_json_writes_json_files_verified_by_row_count(self):
        code, out, _ = self.run_main("--format", "json", *self.only("locations", "landing_events"))
        self.assertEqual(code, 0)
        self.assertEqual(self.files(), ["landing_events.json", "locations.json"])
        with open(os.path.join(self.out, "locations.json"), encoding="utf-8") as f:
            self.assertEqual(len(json.load(f)), 3)
        self.assertEqual([c[c.index("--format") + 1] for c in self.export_calls()], ["json", "json"])
        counts = [c for c in self.calls() if c[c.index("-q") + 1].startswith("select count")]
        self.assertEqual([c[c.index("--format") + 1] for c in counts], ["csv", "csv"])
        self.assertNotIn("convert_snowflake_extract.py", out)
        self.assertIn("converter reads CSV only", out)

    def test_format_json_checks_columns_and_count(self):
        self.set_stub(badheader="LOCATIONS")
        code, _, err = self.run_main("--format", "json", "--table", "locations")
        self.assertEqual(code, 1)
        self.assertIn("lack the column", err)
        self.assertEqual(self.files(), [])
        self.set_stub(count_delta=1)
        code, _, err = self.run_main("--format", "json", "--table", "landing_events")
        self.assertEqual(code, 1)
        self.assertIn("count(*)", err)

    def test_format_defaults_to_csv_and_rejects_others(self):
        self.run_main("--table", "locations")
        self.assertEqual(self.files(), ["locations.csv"])
        code, _, _ = self.run_main("--format", "parquet", "--table", "locations")
        self.assertEqual(code, 2)

    def test_the_snow_sign_in_banner_is_not_part_of_the_file(self):
        for fmt in ("csv", "json"):
            shutil.rmtree(self.out, True)
            self.set_stub(banner=1)
            code, _, _ = self.run_main("--format", fmt, *self.only("locations"))
            self.assertEqual(code, 0, fmt)
            with open(os.path.join(self.out, f"locations.{fmt}"), encoding="utf-8") as f:
                self.assertNotIn("Opening in existing browser session", f.read())

    def test_table_exports_exactly_the_named_tables(self):
        code, out, _ = self.run_main("--table", "landing_events", "locations", "consent_saves")
        self.assertEqual(code, 0)
        self.assertEqual(self.files(), ["landing_events.csv", "locations.csv", "patient_audit_consent_saves.csv"])

    def test_table_rejects_a_typo_and_exclude(self):
        code, _, _ = self.run_main("--table", "no_such_table")
        self.assertIn("unknown table", str(code))
        code, _, err = self.run_main("--table", "locations", "--exclude", "landing_events")
        self.assertEqual(code, 2)
        self.assertIn("do not combine", err)

    def test_limit_caps_the_export_and_the_count_and_writes_a_sample_marker(self):
        code, out, err = self.run_main("--limit", "5", "--table", "locations")
        self.assertEqual(code, 0)
        self.assertEqual(self.export_calls()[0][-1], "select * from PS_DB_INTEGRATION.PS_REFERENCE_DATA.LOCATIONS limit 5")
        self.assertIn("SAMPLE", err)
        self.assertIn("SAMPLE.txt", os.listdir(self.out))
        self.assertNotIn("convert_snowflake_extract.py", out)

    def test_limit_works_with_until_and_the_count_matches_the_cap(self):
        self.run_main("--limit", "5", "--until", "2026-11-17 09:00:00", "--table", "activity_identifications")
        queries = [c[-1] for c in self.calls()]
        self.assertIn("select * from PS_DB_INTEGRATION.BUSINESS.ACTIVITY_IDENTIFICATIONS "
                      "where OCCURRED_AT <= '2026-11-17 09:00:00' limit 5", queries)
        self.assertIn("select count(*) from (select 1 from PS_DB_INTEGRATION.BUSINESS.ACTIVITY_IDENTIFICATIONS "
                      "where OCCURRED_AT <= '2026-11-17 09:00:00' limit 5)", queries)

    def test_limit_must_be_positive(self):
        code, _, err = self.run_main("--limit", "0", "--table", "locations")
        self.assertEqual(code, 2)
        self.assertIn("--limit", err)

    def test_a_sample_and_a_full_export_never_share_a_directory(self):
        self.run_main("--limit", "5", "--table", "locations")
        code, _, err = self.run_main("--table", "locations")
        self.assertEqual(code, 2)
        self.assertIn("holds a sample", err)
        shutil.rmtree(self.out)
        self.run_main("--table", "locations")
        code, _, err = self.run_main("--limit", "5", "--table", "locations")
        self.assertEqual(code, 2)
        self.assertIn("would replace full extract files", err)

    def test_full_default_run_exports_twenty_four_files_and_prints_the_next_step(self):
        code, out, _ = self.run_main()
        self.assertEqual(code, 0)
        self.assertEqual(len(self.files()), 24)
        self.assertIn("python3 convert_snowflake_extract.py --input-dir " + self.out, out)
        self.assertNotIn("--exclude", out.split("Next step")[1])

    def test_next_step_names_excludes_and_idv(self):
        m = mapping()
        jobs = exp.build_jobs(m, ["locations", "consent_saves"], True)
        args = mock.Mock(output_dir="/data/x y")
        cmd = exp.next_step_command(args, jobs, m)
        self.assertIn("--input-dir '/data/x y'", cmd)
        self.assertIn("--exclude locations patient_audit_consent_saves", cmd)
        self.assertTrue(cmd.endswith("--idv"))


class TestValidation(Base):
    def test_identifiers_with_sql_or_shell_are_rejected_before_any_call(self):
        for flag, value in [("--database", "a; drop table x"), ("--role", "R' OR '1'='1"), ("--warehouse", "w h"),
                            ("--connection", "c;rm -rf"), ("--database", "db.schema"), ("--database", "a\n")]:
            argv = {"--connection": "c", "--database": "D", "--output-dir": self.out}
            argv[flag] = value
            code, _, err = self.run_main(*[x for kv in argv.items() for x in kv], base=False)
            self.assertEqual(code, 2, (flag, value))
            self.assertIn(flag, err)
        self.assertEqual(self.calls(), [])
        self.assertFalse(os.path.exists(self.out))

    def test_connection_may_contain_a_hyphen_but_database_may_not(self):
        self.assertEqual(exp.validate_identifier("--connection", "astra-dev", exp.CONNECTION), "astra-dev")
        with self.assertRaises(ValueError):
            exp.validate_identifier("--database", "astra-dev")

    def test_until_builds_the_where_clause_for_event_tables_only(self):
        self.run_main("--until", "2026-11-17 09:00:00", *self.only("activity_identifications", "locations"))
        queries = [c[c.index("-q") + 1] for c in self.calls()]
        self.assertIn("select * from PS_DB_INTEGRATION.BUSINESS.ACTIVITY_IDENTIFICATIONS "
                      "where OCCURRED_AT <= '2026-11-17 09:00:00'", queries)
        self.assertIn("select count(*) from PS_DB_INTEGRATION.BUSINESS.ACTIVITY_IDENTIFICATIONS "
                      "where OCCURRED_AT <= '2026-11-17 09:00:00'", queries)
        locations = [q for q in queries if "LOCATIONS" in q]
        self.assertEqual(len(locations), 2)
        self.assertTrue(all("where" not in q for q in locations))

    def test_malformed_until_is_rejected(self):
        for bad in ["2026-11-17", "2026-11-17T09:00:00", "2026-11-17 09:00:00'; drop table x; --", "2026-13-45 00:00:00",
                    "2026-11-17 09:00:00\n", "now", ""]:
            code, _, err = self.run_main("--until", bad)
            self.assertEqual(code, 2, bad)
            self.assertIn("--until", err)
        self.assertEqual(self.calls(), [])

    def test_output_directory_inside_the_repository_is_refused(self):
        for inside in (HERE, REPO_ROOT, os.path.join(REPO_ROOT, "..", os.path.basename(REPO_ROOT), "x")):
            target = os.path.join(inside, "exported-here")
            code, _, err = self._main_with_out(target)
            self.assertEqual(code, 2)
            self.assertIn("--output-dir is inside the repository", err)
            self.assertFalse(os.path.exists(os.path.join(inside, "exported-here")))
        self.assertEqual(self.calls(), [])

    def _main_with_out(self, target):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            try:
                code = exp.main(["--connection", "c", "--database", "D", "--output-dir", target])
            except SystemExit as e:
                code = e.code
        return code, "", err.getvalue()

    def test_a_symlink_into_the_repository_is_refused(self):
        link = os.path.join(self.tmp, "link")
        os.symlink(HERE, link)
        code, _, err = self._main_with_out(os.path.join(link, "sub"))
        self.assertEqual(code, 2)
        self.assertIn("inside the repository", err)


class TestAtomicWrite(Base):
    def test_a_failing_export_leaves_no_final_file_and_no_temp_file(self):
        self.set_stub(fail="LOCATIONS")
        code, out, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertEqual(self.files(), [])
        self.assertIn("locations", err)
        self.assertIn("FAILED", out)

    def test_an_empty_export_leaves_nothing(self):
        self.set_stub(empty="LOCATIONS")
        code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertEqual(self.files(), [])
        self.assertIn("empty", err)

    def test_a_wrong_header_is_a_failure_that_names_missing_columns(self):
        self.set_stub(badheader="ACTIVITY_IDENTIFICATIONS")
        code, _, err = self.run_main(*self.only("activity_identifications"))
        self.assertEqual(code, 1)
        self.assertEqual(self.files(), [])
        self.assertIn("header lacks", err)
        self.assertIn("EVENT_ID", err)

    def test_a_locations_header_is_checked_against_the_mapping_columns(self):
        self.set_stub(badheader="LOCATIONS")
        code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertIn("TENANT_ID", err)

    def test_the_file_is_a_csv_with_embedded_newlines_and_quotes_intact(self):
        self.run_main(*self.only("locations"))
        with open(os.path.join(self.out, "locations.csv"), newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[1][1], 'say "hi"\nsecond line')

    def test_the_data_goes_to_a_hidden_temp_name_while_exporting(self):
        seen = []
        real = exp._run

        def spy(command, stdout):
            if "select *" in command[-1]:
                seen.append(sorted(os.listdir(self.out)))
            return real(command, stdout)
        with mock.patch.object(exp, "_run", spy):
            self.run_main(*self.only("locations"))
        self.assertEqual(len(seen), 1)
        self.assertEqual(len(seen[0]), 1)
        self.assertRegex(seen[0][0], r"^\.locations\..*\.tmp$")
        self.assertEqual(self.files(), ["locations.csv"])

    def test_missing_snow_cli_is_a_clear_failure(self):
        with mock.patch.dict(os.environ, {"PATH": self.tmp}):
            code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertIn("snow CLI was not found", err)
        self.assertEqual(self.files(), [])


class TestKeepGoing(Base):
    def test_default_stops_at_the_first_failure(self):
        self.set_stub(fail="PATIENT_AUDIT_CREATIONS")
        code, out, _ = self.run_main()
        self.assertEqual(code, 1)
        self.assertEqual(len(self.export_calls()), 1)
        self.assertEqual(self.files(), [])
        self.assertIn("Stopped at the first failure", out)
        self.assertNotIn("Next step", out)

    def test_keep_going_continues_and_still_exits_non_zero(self):
        self.set_stub(fail="PATIENT_AUDIT_CREATIONS")
        code, out, err = self.run_main("--keep-going")
        self.assertEqual(code, 1)
        self.assertEqual(len(self.files()), 23)
        self.assertNotIn("patient_audit_creations.csv", self.files())
        self.assertIn("1 table(s) failed", err)
        self.assertIn("FAILED", out)
        self.assertNotIn("Next step", out)


class TestVerifyAndResume(Base):
    def test_count_match_passes_and_runs_one_count_per_table(self):
        code, _, _ = self.run_main(*self.only("locations", "activity_identifications"))
        self.assertEqual(code, 0)
        counts = [c for c in self.calls() if c[c.index("-q") + 1].startswith("select count")]
        self.assertEqual(len(counts), 2)

    def test_count_mismatch_fails_with_both_numbers_and_the_difference(self):
        self.set_stub(count_delta=2)
        code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertIn("3 data rows", err)
        self.assertIn("count(*) says 5", err)
        self.assertIn("difference -2", err)
        self.assertIn("still receiving events", err)
        self.assertEqual(self.files(), [])

    def test_a_failing_count_query_fails_the_table(self):
        self.set_stub(count_fail="LOCATIONS")
        code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(code, 1)
        self.assertIn("count query failed", err)
        self.assertEqual(self.files(), [])

    def test_no_verify_skips_the_count(self):
        self.set_stub(count_delta=2)
        code, out, _ = self.run_main("--no-verify", *self.only("locations"))
        self.assertEqual(code, 0)
        self.assertEqual(len(self.calls()), 1)
        self.assertIn("--no-verify", out)

    def test_no_verify_still_checks_the_header(self):
        self.set_stub(badheader="LOCATIONS")
        code, _, _ = self.run_main("--no-verify", *self.only("locations"))
        self.assertEqual(code, 1)

    def test_resume_skips_a_verified_file_and_force_exports_again(self):
        self.run_main(*self.only("locations"))
        before = len(self.export_calls())
        code, out, _ = self.run_main(*self.only("locations"))
        self.assertEqual(code, 0)
        self.assertEqual(len(self.export_calls()), before)
        self.assertIn("skipped (verified)", out)
        self.run_main("--force", *self.only("locations"))
        self.assertEqual(len(self.export_calls()), before + 1)

    def test_resume_exports_again_when_the_existing_file_does_not_verify(self):
        self.run_main(*self.only("locations"))
        path = os.path.join(self.out, "locations.csv")
        with open(path, "w") as f:
            f.write("WRONG\n1\n")
        before = len(self.export_calls())
        code, out, _ = self.run_main(*self.only("locations"))
        self.assertEqual(code, 0)
        self.assertEqual(len(self.export_calls()), before + 1)
        self.assertIn("exported", out)
        with open(path) as f:
            self.assertNotIn("WRONG", f.read())

    def test_resume_exports_again_when_the_count_no_longer_matches(self):
        self.run_main(*self.only("locations"))
        self.set_stub(count_delta=5)
        before = len(self.export_calls())
        code, _, err = self.run_main(*self.only("locations"))
        self.assertEqual(len(self.export_calls()), before + 1)
        self.assertEqual(code, 1)
        self.assertIn("difference", err)

    def test_summary_table_and_next_step(self):
        code, out, _ = self.run_main(*self.only("locations", "activity_identifications"))
        self.assertEqual(code, 0)
        self.assertRegex(out, r"file\s+rows\s+size MB\s+seconds\s+status")
        self.assertRegex(out, r"locations\.csv\s+3\s+\d+\.\d\s+\d+\.\d\s+exported")
        self.assertIn("--exclude", out.split("Next step")[1])


class TestPermissions(Base):
    def test_directory_0700_and_files_0600(self):
        self.run_main(*self.only("locations"))
        self.assertEqual(stat.S_IMODE(os.stat(self.out).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.join(self.out, "locations.csv")).st_mode), 0o600)

    def test_permissive_umask_does_not_widen_them(self):
        old = os.umask(0)
        try:
            self.run_main(*self.only("locations"))
        finally:
            os.umask(old)
        self.assertEqual(stat.S_IMODE(os.stat(self.out).st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.join(self.out, "locations.csv")).st_mode), 0o600)


class TestNoDataInOutput(Base):
    def test_no_row_value_in_stdout_or_stderr_on_success_or_failure(self):
        _, out, err = self.run_main(*self.only("locations", "activity_identifications"))
        self.assertNotIn(SECRET, out + err)
        self.assertNotIn("say", out + err)
        self.set_stub(fail="LOCATIONS", count_delta=1)
        _, out, err = self.run_main("--force", "--keep-going", *self.only("locations", "activity_identifications"))
        self.assertNotIn(SECRET, out + err)
        self.assertNotIn("partial", out + err)

    def test_first_line_of_a_clean_stderr_is_shown_and_cut_to_one_line(self):
        self.set_stub(fail="LOCATIONS", stderr="ERROR 001: no access to table\nsecond line")
        _, _, err = self.run_main(*self.only("locations"))
        self.assertIn("ERROR 001: no access to table", err)
        self.assertNotIn("second line", err)

    def test_stderr_that_looks_like_row_data_is_withheld(self):
        self.set_stub(fail="LOCATIONS", stderr=f"bad row: {SECRET},x,\"y\"")
        _, out, err = self.run_main(*self.only("locations"))
        self.assertNotIn(SECRET, out + err)
        self.assertIn("withheld", err)

    def test_safe_stderr_line(self):
        self.assertEqual(exp.safe_stderr_line(""), "")
        self.assertEqual(exp.safe_stderr_line("a\nb"), "a")
        self.assertIn("withheld", exp.safe_stderr_line("x" * 500))


if __name__ == "__main__":
    unittest.main()
