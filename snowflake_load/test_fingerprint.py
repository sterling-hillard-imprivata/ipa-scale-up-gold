#!/usr/bin/env python3
"""Tests for fingerprint.py and the fingerprint the converter writes into conversion-report.json. Fixtures are
fabricated. The expected values are computed here from the source CSVs with code of their own (zlib and
calendar, not the converter's helpers), so the converter is not checked against itself.

    python3 -m unittest test_fingerprint
"""

import calendar
import csv
import json
import os
import time
import unittest
import zlib

import fingerprint as fp
import load_snowflake_extract as driver
import ch_access
import conversion_report
from test_convert_snowflake_extract import (
    ACTIVITY_HEADER, VERIFICATION_HEADER, Workspace, exclude_unfixtured_args,
    fake_id, meta, write_csv, write_fixture_extracts,
)

# A mix of timestamp spellings, a time before 1970, non-ASCII and empty strings.
TIMES = ["2025-03-04T05:06:07.999999", "2025-03-04 05:06:08Z", "1969-12-31T23:59:58.5",
         "2026-01-01T00:00:00.123456789", "2025-03-04T05:06:07"]
TENANTS = ["tenant-alpha", "ténant-日本-\U0001f600", "tenant-alpha", "", "tenant-beta"]


def source_fingerprint(directory, source, keep=lambda row: True, columns=("EVENT_ID", "TENANT_ID", "OCCURRED_AT")):
    """The expected fingerprint of a source CSV, worked out directly from its rows."""
    out = {"count": 0, "sums": [0, 0], "seconds": []}
    with open(os.path.join(directory, source + ".csv"), newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if not keep(row):
                continue
            out["count"] += 1
            for i, name in enumerate(columns[:2]):
                out["sums"][i] += zlib.crc32(row[name].encode("utf-8"))
            if len(columns) == 3:
                stamp = row[columns[2]]
                out["seconds"].append(calendar.timegm(time.strptime(stamp[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")))
    return out


def merged(parts):
    total = {"count": 0, "sums": [0, 0], "seconds": []}
    for p in parts:
        total["count"] += p["count"]
        total["sums"] = [a + b for a, b in zip(total["sums"], p["sums"])]
        total["seconds"] += p["seconds"]
    return total


def event_row(header, n, tenant, stamp, **extra):
    row = meta("Identification", "Activity", n, TENANT_ID=tenant, OCCURRED_AT=stamp, **extra)
    row["EVENT_ID"] = fake_id(n) if n != 4 else ""      # one empty event id
    return {"CREATED_BY": "c", "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "MATCHES": "[]", **row}


def write_varied_activity(directory):
    """Replace the two activity files with rows whose times, tenants and event ids differ (one event id and
    one tenant id empty, one tenant id non-ASCII, one time before 1970): 3 identification rows and 2
    verification rows, which feed one Bronze table."""
    write_csv(directory, "activity_identifications", ACTIVITY_HEADER,
              [event_row(ACTIVITY_HEADER, n, TENANTS[n - 1], TIMES[n - 1]) for n in (1, 2, 3)])
    write_csv(directory, "activity_verifications", VERIFICATION_HEADER,
              [{**meta("Verification", "Activity", n, TENANT_ID=TENANTS[n - 1], OCCURRED_AT=TIMES[n - 1]),
                "PATIENT_ID": fake_id(500 + n), "CREATED_TIMESTAMP": "2025-03-04T05:06:07",
                "IDENTIFIER": json.dumps({"tag": "m", "value": "v"}), "MATCH": "null"} for n in (4, 5)])


class TestUnits(unittest.TestCase):
    def test_whole_seconds_round_down_and_read_utc(self):
        """The fingerprint uses whole seconds rounded down, matching floor() in the ClickHouse query."""
        self.assertEqual(fp.whole_seconds("1970-01-01T00:00:01.999"), 1)
        self.assertEqual(fp.whole_seconds("1969-12-31T23:59:58.5"), -2)
        self.assertEqual(fp.whole_seconds("2025-03-04 05:06:07Z"), calendar.timegm((2025, 3, 4, 5, 6, 7)))

    def test_whole_seconds_reject_other_shapes(self):
        """A time the fingerprint cannot read must raise, never be guessed."""
        for bad in ["", "2025-03-04", "2025-13-04T05:06:07", "2025-03-04T24:00:00", "yesterday", "2025-03-04T05:06:07+02:00"]:
            with self.assertRaises(ValueError, msg=bad):
                fp.whole_seconds(bad)

    def test_fingerprints_survive_json_and_variant_files_add_up(self):
        """The report stores fingerprints as JSON and the driver adds the variant files of a table together."""
        a, b = fp.Fingerprint(), fp.Fingerprint()
        a.add_event("e1", "t1", "2025-01-01T00:00:10")
        b.add_event("e2", "t2", "2025-01-01T00:00:05")
        b.add_event("e3", "t2", "2025-01-01T00:00:30")
        total = fp.sum_of([fp.Fingerprint.from_dict(json.loads(json.dumps(x.as_dict()))) for x in (a, b)])
        self.assertEqual(total.values["count"], 3)
        self.assertEqual((total.values["seconds_min"], total.values["seconds_max"]),
                         (fp.whole_seconds("2025-01-01T00:00:05"), fp.whole_seconds("2025-01-01T00:00:30")))
        self.assertEqual(fp.sum_of([fp.Fingerprint(), a]).values, a.values)    # an empty part changes nothing

    def test_differences_name_the_components(self):
        """The driver's message is built from the components this returns."""
        expected, empty = fp.Fingerprint(), fp.Fingerprint()
        expected.add_event("e1", "t1", "2025-01-01T00:00:10")
        after = fp.Fingerprint()
        after.add_event("e1", "t1", "2025-01-01T00:00:11")
        self.assertEqual(fp.differences(expected, empty, after), ["seconds_sum", "seconds_min", "seconds_max"])
        # with rows there before, the earliest and latest time are not compared
        before = fp.Fingerprint()
        before.add_event("old", "old-tenant", "2020-01-01T00:00:00")
        both = before.plus(expected)
        self.assertEqual(fp.differences(expected, before, both), [])

    def test_a_clickhouse_row_parses_into_a_fingerprint_and_a_short_row_is_rejected(self):
        """An empty table must read as 'no earliest or latest time', not as 1970."""
        self.assertEqual(fp.parse_clickhouse_row("activity_events", "0\t0\t0\t0\t0\t0\n").values["seconds_min"], None)
        got = fp.parse_clickhouse_row("locations", "2\t10\t20\n")
        self.assertEqual(got.values, {"count": 2, "tenant_crc_sum": 10, "id_crc_sum": 20})
        with self.assertRaises(ValueError):
            fp.parse_clickhouse_row("locations", "2\t10\n")

    def test_the_query_can_be_bounded_by_event_time_but_locations_never_is(self):
        self.assertNotIn("WHERE", fp.query_for("activity_events"))
        self.assertTrue(fp.query_for("activity_events", 1234).endswith("WHERE metadata_occurredAt <= 1234"))
        self.assertNotIn("WHERE", fp.query_for("locations", 1234))

    def test_the_upper_bound_is_the_last_millisecond_of_the_newest_second_written(self):
        written = fp.Fingerprint()
        self.assertIsNone(fp.upper_bound_ms(written))  # no event row written
        written.add_event("e1", "t1", "2026-12-14 13:55:00.477")
        written.add_event("e2", "t1", "2026-12-14 12:12:24.188")
        newest_second = fp.whole_seconds("2026-12-14 13:55:00")
        self.assertEqual(fp.upper_bound_ms(written), (newest_second + 1) * 1000 - 1)
        self.assertIsNone(fp.upper_bound_ms(fp.Fingerprint(fp.LOCATIONS_KIND)))


class TestConverterFingerprint(Workspace):
    def setUp(self):
        super().setUp()
        write_fixture_extracts(self.input_dir)
        write_varied_activity(self.input_dir)

    def converted(self, *args):
        self.run_main(*exclude_unfixtured_args(), *args)
        with open(self.out("conversion-report.json")) as f:
            report = json.load(f)
        return report, conversion_report.expected_fingerprints(report)

    def assert_event_fingerprint(self, got, expected):
        v = got.values
        self.assertEqual((v["count"], v["event_id_crc_sum"], v["tenant_crc_sum"]),
                         (expected["count"], expected["sums"][0], expected["sums"][1]))
        self.assertEqual((v["seconds_sum"], v["seconds_min"], v["seconds_max"]),
                         (sum(expected["seconds"]), min(expected["seconds"]), max(expected["seconds"])))

    def test_variant_files_add_up_and_match_the_source_rows(self):
        """The expected values are computed from the CSV with separate code, so the converter is not checked against itself."""
        report, fps = self.converted()
        expected = merged([source_fingerprint(self.input_dir, "activity_identifications"),
                           source_fingerprint(self.input_dir, "activity_verifications")])
        self.assertEqual(expected["count"], 5)
        self.assert_event_fingerprint(fps["activity_events"], expected)
        self.assertEqual(fps["activity_events"].values["seconds_min"], -2)       # the 1969 time
        files = [r for r in report if r["table"] == "activity_events"]
        self.assertEqual(sorted(r["fingerprint"]["count"] for r in files), [2, 3])

    def test_rows_the_configuration_filter_drops_are_not_counted(self):
        """Only rows that are written are loaded, so only they may be in the fingerprint."""
        _, fps = self.converted()
        expected = source_fingerprint(self.input_dir, "configuration_audit", keep=lambda r: r["NAME"] == "custom-settings")
        everything = source_fingerprint(self.input_dir, "configuration_audit")
        self.assertEqual((expected["count"], everything["count"]), (1, 2))
        self.assert_event_fingerprint(fps["configuration_audit_events"], expected)
        _, fps_all = self._again("--all-config")
        self.assert_event_fingerprint(fps_all["configuration_audit_events"], everything)

    def _again(self, *args):
        self.output_dir = os.path.join(self._tmp.name, "out-again")
        return self.converted(*args)

    def test_locations_fingerprint_uses_tenant_and_id(self):
        """Locations have no event time or event id."""
        _, fps = self.converted()
        expected = source_fingerprint(self.input_dir, "locations", columns=("TENANT_ID", "ID"))
        self.assertEqual(fps["locations"].values,
                         {"count": 2, "tenant_crc_sum": expected["sums"][0], "id_crc_sum": expected["sums"][1]})

    def test_limit_rows_and_jobs(self):
        """A trial and a parallel run must give the same fingerprint as a serial one."""
        _, one = self.converted("--limit-rows", "1")
        self.assertEqual(one["activity_events"].values["count"], 2)             # one row from each variant file
        _, serial = self._again()
        _, parallel = self._again("--jobs", "3")
        self.assertEqual({t: f.values for t, f in serial.items()}, {t: f.values for t, f in parallel.items()})

    def test_the_idv_table_has_no_fingerprint_and_is_left_out(self):
        """The driver does not load the IDV table."""
        report, fps = self.converted("--idv")
        idv = [r for r in report if r["table"] == "idv_proofing_events_silver_mv"]
        self.assertEqual(len(idv), 1)
        self.assertIsNone(idv[0]["fingerprint"])
        self.assertNotIn("idv_proofing_events_silver_mv", fps)

    def test_a_report_without_fingerprints_is_refused(self):
        """Refusing is safer than loading with no check."""
        report, _ = self.converted()
        del report[0]["fingerprint"]
        with self.assertRaises(ch_access.DriverError) as caught:
            conversion_report.expected_fingerprints(report)
        self.assertIn("has no fingerprint in the conversion report", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
