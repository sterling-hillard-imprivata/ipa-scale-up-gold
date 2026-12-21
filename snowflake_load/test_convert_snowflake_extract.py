#!/usr/bin/env python3
"""Tests for convert_snowflake_extract.py. Every fixture is fabricated: made-up ids, names and
values, never taken from an extract.

    python3 -m unittest test_convert_snowflake_extract

The round-trip test (TestRoundTrip) loads converted fixtures into a throwaway local ClickHouse that
has the real Bronze tables. It needs docker (or podman as `docker`) and the clickhouse-with-goose
image, and is skipped without them.
"""

import contextlib
import csv
import datetime
import gzip
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import uuid

import convert_snowflake_extract as conv
from convert_snowflake_extract import ConversionError, NULL

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
LOADER = os.path.join(REPO_ROOT, "common", "load_clickhouse.py")
MAPPING, SCHEMA = conv.load_config(os.path.join(HERE, "snowflake_extract_mapping.json"),
                                   os.path.join(HERE, "bronze_schema.json"))

META_HEADER = ["VERSION", "EVENT_ID", "TENANT_ID", "ACTOR_USER_ID", "EVENT_NAME", "ACTION_TYPE",
               "OCCURRED_AT", "WORKFLOW_ID", "SERVICE_NAME"]
OCCURRED = "2025-03-04T05:06:07.123456"
OCCURRED_MS = int(datetime.datetime(2025, 3, 4, 5, 6, 7, tzinfo=datetime.timezone.utc).timestamp()) * 1000 + 123


def fake_id(n: int) -> str:
    return str(uuid.UUID(int=n))


def meta(action_type, event_name="Fabricated", n=1, **overrides):
    values = {"VERSION": "1.0.0", "EVENT_ID": fake_id(n), "TENANT_ID": "tenant-alpha", "ACTOR_USER_ID": "",
              "EVENT_NAME": event_name, "ACTION_TYPE": action_type, "OCCURRED_AT": OCCURRED,
              "WORKFLOW_ID": fake_id(1000 + n), "SERVICE_NAME": "fakeservice"}
    values.update(overrides)
    return values


def write_csv(directory, name, header, rows):
    """rows are dicts keyed by column name; missing columns are written empty."""
    with open(os.path.join(directory, name + ".csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        for row in rows:
            w.writerow([row.get(h, "") for h in header])


def read_output(path):
    with gzip.open(path, "rt", newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    return rows[0], [dict(zip(rows[0], r)) for r in rows[1:]]


class Workspace(unittest.TestCase):
    """A temp input directory and output directory per test."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.input_dir = os.path.join(self._tmp.name, "in")
        self.output_dir = os.path.join(self._tmp.name, "out")
        os.makedirs(self.input_dir)

    def out(self, name):
        return os.path.join(self.output_dir, name)

    def run_main(self, *args):
        """Run the CLI; returns (stdout, stderr). A failure exits through SystemExit."""
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            conv.main(["--input-dir", self.input_dir, "--output-dir", self.output_dir, *args])
        return out.getvalue(), err.getvalue()

    def run_main_expecting_exit(self, *args):
        with self.assertRaises(SystemExit) as caught:
            self.run_main(*args)
        return str(caught.exception.code)


# Fixture files for the sources the tests convert. Each writes one or more rows; the values are made up.
CREATION_HEADER = META_HEADER + ["PATIENT_ID", "RACE", "DATE_OF_BIRTH", "SEX", "CREATED_BY", "CREATED_AT",
                                 "CREATED_TIMESTAMP", "IDENTIFIERS", "CONSENT_ID", "ASSURANCE_LEVEL", "SOURCE",
                                 "LOCATION_ID"]
TRICKY = 'it\'s a "quote", back\\slash\nand a line'


def creation_rows():
    return [
        {**meta("PatientCreation", "PatientAudit", 1), "PATIENT_ID": fake_id(501), "RACE": "RaceA",
         "DATE_OF_BIRTH": "1990-01-02", "SEX": "SexA", "CREATED_BY": "creator-1", "CREATED_AT": "Mon 01 Jan",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "CONSENT_ID": fake_id(900), "ASSURANCE_LEVEL": "LEVEL1",
         "SOURCE": "Kiosk", "LOCATION_ID": fake_id(700),
         "IDENTIFIERS": json.dumps([{"tag": "urn:oid:1.2.3", "value": TRICKY}, {"tag": "mrn", "value": "m-1"}])},
        {**meta("PatientCreation", "PatientAudit", 2), "PATIENT_ID": fake_id(502), "CREATED_BY": "creator-2",
         "DATE_OF_BIRTH": "1991-03-04", "CREATED_TIMESTAMP": "2025-03-04T05:06:07.5", "IDENTIFIERS": "[]"},
    ]


ACTIVITY_HEADER = META_HEADER + ["MATCHES", "CREATED_BY", "CREATED_AT", "DATE_OF_BIRTH", "CREATED_TIMESTAMP",
                                 "SOURCE", "LOCATION_ID"]
VERIFICATION_HEADER = META_HEADER + ["PATIENT_ID", "IDENTIFIER", "MATCH", "CREATED_BY", "CREATED_AT",
                                     "CREATED_TIMESTAMP", "SOURCE", "LOCATION_ID"]
ENROLLMENT_HEADER = META_HEADER + ["USER_ID", "CREATED_BY", "CREATED_AT", "CREATED_TIMESTAMP", "AUTHENTICATOR_ID",
                                   "CATALOG_ID", "PHOTO_ID", "DEVICE_INFO", "ANALYSIS_RESULT", "SOURCE"]
CONFIG_HEADER = META_HEADER + ["NAME", "VALUE", "ACTION", "TRIGGERED_TIMESTAMP", "TRIGGERED_BY"]
HL7_HEADER = META_HEADER + ["OUTBOUND_EVENT_ID", "OFFSET", "CREATED_TIMESTAMP", "UPDATED_TIMESTAMP", "ERRORED",
                            "HL7_SENT_TIMESTAMP", "CREATED_BY", "PATIENT_ID", "PROCESSED"]
LOCATION_HEADER = ["ID", "EXTERNAL_ID", "NAME", "METADATA", "IS_ARCHIVED", "CREATED_BY", "CREATED_TIMESTAMP",
                   "MODIFIED_BY", "MODIFIED_TIMESTAMP", "TENANT_ID"]
IDV_HEADER = ["INQUIRY_ID", "TEMPLATE_ID", "TEMPLATE_TYPE", "STATUS", "VERIFICATIONS", "CREATED_AT", "STARTED_AT",
              "COMPLETED_AT", "ACTION_TYPE", "ACTOR_USER_ID", "EVENT_ID", "EVENT_NAME", "OCCURRED_AT", "TENANT_ID",
              "VERSION", "WORKFLOW_ID", "VENDOR_ENVIRONMENT", "REFERENCE_ID"]


def write_fixture_extracts(directory):
    """One fabricated file for each kind of conversion the tests exercise."""
    write_csv(directory, "patient_audit_creations", CREATION_HEADER, creation_rows())
    match = {"patientId": fake_id(601), "identifiers": [{"tag": "t1", "value": "v1"}], "matchingScore": 87}
    write_csv(directory, "activity_identifications", ACTIVITY_HEADER, [
        {**meta("Identification", "Activity", 3), "CREATED_BY": "c", "CREATED_TIMESTAMP": "2025-03-04T05:06:07",
         "MATCHES": json.dumps([match, {"patientId": fake_id(602), "identifiers": []}])},
        {**meta("Identification", "Activity", 4), "CREATED_BY": "c", "CREATED_TIMESTAMP": "2025-03-04T05:06:07",
         "MATCHES": "[]"},
    ])
    write_csv(directory, "activity_verifications", VERIFICATION_HEADER, [
        {**meta("Verification", "Activity", 5), "PATIENT_ID": fake_id(503), "CREATED_BY": "c",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "IDENTIFIER": json.dumps({"tag": "mrn", "value": "m-2"}),
         "MATCH": json.dumps(match)},
        {**meta("Verification", "Activity", 6), "PATIENT_ID": fake_id(504), "CREATED_BY": "c",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "IDENTIFIER": json.dumps({"tag": "mrn", "value": "m-3"}),
         "MATCH": "null"},
    ])
    analysis = {"quality": 0.5, "qualityThreshold": 1, "livenessProbability": 0.25,
                "metadata": {"EngineName": "e", "Nested": {"a": [1, 2]}, "Count": 3},
                "livenessValidness": {"brightness": 1.5, "livenessIsValid": True, "livenessFeedback": ["f1", "f2"]}}
    write_csv(directory, "face_biometric_enrollments", ENROLLMENT_HEADER, [
        {**meta("Enrollment", "FaceBiometric", 7), "USER_ID": "user-1", "CREATED_BY": "c",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "AUTHENTICATOR_ID": "auth-1", "CATALOG_ID": "cat-1",
         "PHOTO_ID": fake_id(800), "SOURCE": "Kiosk",
         "DEVICE_INFO": json.dumps({"deviceId": "dev-1", "deviceName": "Cam", "frameRate": 30, "height": 480,
                                    "width": 640}),
         "ANALYSIS_RESULT": json.dumps(analysis)},
    ])
    write_csv(directory, "face_biometric_deletions", META_HEADER + [
        "USER_ID", "AUTHENTICATOR_ID", "CATALOG_ID", "CREATED_BY", "CREATED_AT", "CREATED_TIMESTAMP"], [
        {**meta("Deletion", "FaceBiometric", 8), "USER_ID": "user-1", "CATALOG_ID": "cat-1",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07"}])
    settings = json.dumps({"Settings": {"minimumDataRetentionPeriod": {"Value": 36}}})
    write_csv(directory, "configuration_audit", CONFIG_HEADER, [
        {**meta("ConfigurationSnapshot", "Configuration", 9), "NAME": "custom-settings",
         "VALUE": json.dumps(settings), "ACTION": "Update", "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07",
         "TRIGGERED_BY": "someone"},
        {**meta("ConfigurationSnapshot", "Configuration", 10), "NAME": "other-settings",
         "VALUE": json.dumps("{}"), "ACTION": "Update", "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"},
    ])
    write_csv(directory, "hl7_outbound_photo_uploads", HL7_HEADER, [
        {**meta("PhotoUpload", "Hl7Outbound", 11), "OUTBOUND_EVENT_ID": fake_id(950), "OFFSET": "42",
         "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "UPDATED_TIMESTAMP": "2025-03-04T05:06:08",
         "ERRORED": "True", "CREATED_BY": "c", "PATIENT_ID": fake_id(505), "PROCESSED": "False"}])
    write_csv(directory, "locations", LOCATION_HEADER, [
        {"ID": fake_id(701), "EXTERNAL_ID": "ext-1", "NAME": "Loc One", "METADATA": json.dumps({"floor": 2}),
         "IS_ARCHIVED": "True", "CREATED_BY": "c", "CREATED_TIMESTAMP": "2024-01-02T03:04:05.123456789",
         "MODIFIED_BY": "m", "MODIFIED_TIMESTAMP": "2024-02-03T04:05:06", "TENANT_ID": "tenant-alpha"},
        {"ID": fake_id(702), "NAME": "Loc Two", "METADATA": "", "IS_ARCHIVED": "False",
         "CREATED_TIMESTAMP": "2024-01-02T03:04:05", "TENANT_ID": "tenant-beta"},
    ])
    write_csv(directory, "id_proofing_inquiries", IDV_HEADER, [
        {"INQUIRY_ID": "inq_1", "TEMPLATE_TYPE": "patient-account", "STATUS": "SUCCEEDED",
         "VERIFICATIONS": json.dumps([{"verificationId": "v1"}, {"verificationId": "v2"}]),
         "COMPLETED_AT": "2025-03-04T05:06:07", "OCCURRED_AT": OCCURRED, "TENANT_ID": "tenant-alpha",
         "VENDOR_ENVIRONMENT": "prod"},
        {"INQUIRY_ID": "inq_2", "TEMPLATE_TYPE": "epcs", "STATUS": "EXPIRED", "VERIFICATIONS": "[]",
         "OCCURRED_AT": OCCURRED, "TENANT_ID": "tenant-beta", "VENDOR_ENVIRONMENT": "sandbox"},
    ])


# The default-on sources the fixtures above do not cover are excluded when the CLI runs on them.
FIXTURE_SOURCES = {"patient_audit_creations", "activity_identifications", "activity_verifications",
                   "face_biometric_enrollments", "face_biometric_deletions", "configuration_audit",
                   "hl7_outbound_photo_uploads", "locations"}


def exclude_unfixtured_sources():
    defaults = {e["source"] for e in MAPPING["entries"] if e["default"]}
    return sorted(defaults - FIXTURE_SOURCES)


class TestMask(unittest.TestCase):
    def test_letters_digits_and_uuids_are_masked(self):
        self.assertEqual(conv.mask("Abc-123 xyz"), "a-9 a")
        self.assertEqual(conv.mask(fake_id(5)), "<uuid>")

    def test_output_is_cut(self):
        self.assertLessEqual(len(conv.mask("-" * 500)), 40)


class TestParseType(unittest.TestCase):
    def test_nullable_scalar(self):
        t = conv.parse_type("Nullable(Int64)")
        self.assertEqual((t.kind, t.nullable), ("Int64", True))

    def test_nested_array_of_tuple(self):
        t = conv.parse_type("Array(Tuple(patientId String, identifiers Array(Tuple(tag String, value String)), "
                            "matchingScore Float32))")
        self.assertEqual(t.kind, "Array")
        names = [n for n, _ in t.args[0].args]
        self.assertEqual(names, ["patientId", "identifiers", "matchingScore"])
        self.assertEqual(t.args[0].args[1][1].args[0].args[0][0], "tag")

    def test_map_and_datetime64(self):
        self.assertEqual([a.kind for a in conv.parse_type("Map(String, String)").args], ["String", "String"])
        t = conv.parse_type("Nullable(DateTime64(9, 'UTC'))")
        self.assertEqual((t.kind, t.args, t.nullable), ("DateTime64", [9], True))

    def test_unknown_type_is_an_error(self):
        with self.assertRaisesRegex(ConversionError, "unsupported Bronze column type"):
            conv.parse_type("Decimal(10, 2)")

    def test_every_type_in_the_committed_schema_parses(self):
        for table, columns in SCHEMA.items():
            for column in columns:
                conv.parse_type(column["type"])


class TestTimestamps(unittest.TestCase):
    def test_epoch_ms_with_and_without_fraction(self):
        self.assertEqual(conv.iso_to_epoch_ms("1970-01-01T00:00:01"), 1000)
        self.assertEqual(conv.iso_to_epoch_ms("2025-03-04T05:06:07.123456"), OCCURRED_MS)
        self.assertEqual(conv.iso_to_epoch_ms("2025-03-04T05:06:07.5"), OCCURRED_MS - 123 + 500)

    def test_a_space_and_a_trailing_z_are_accepted(self):
        self.assertEqual(conv.iso_to_epoch_ms("2025-03-04 05:06:07.123Z"), OCCURRED_MS)

    def test_before_1970(self):
        self.assertEqual(conv.iso_to_epoch_ms("1969-12-31T23:59:59"), -1000)

    def test_rejects_malformed_and_impossible_values(self):
        for bad in ["", "2025-03-04", "yesterday", "2025-13-04T05:06:07", "2025-02-30T05:06:07",
                    "2025-03-04T25:06:07", "2025-03-04T05:61:07", "2025-03-04T05:06:07.1234567890"]:
            with self.assertRaises(ValueError, msg=bad):
                conv.iso_to_epoch_ms(bad)

    def test_datetime64_pads_and_cuts_the_fraction(self):
        self.assertEqual(conv.iso_to_datetime64("2024-01-02T03:04:05", 3), "2024-01-02 03:04:05.000")
        self.assertEqual(conv.iso_to_datetime64("2024-01-02T03:04:05.123456", 3), "2024-01-02 03:04:05.123")
        self.assertEqual(conv.iso_to_datetime64("2024-01-02T03:04:05.1", 9), "2024-01-02 03:04:05.100000000")
        self.assertEqual(conv.iso_to_datetime64("2024-01-02T03:04:05.123456789Z", 9), "2024-01-02 03:04:05.123456789")


class TestScalars(unittest.TestCase):
    def test_ints(self):
        self.assertEqual(conv.to_int("-12"), -12)
        self.assertEqual(conv.to_int(7.0), 7)
        for bad in ["1.5", "abc", "", True, 1.5, None]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                conv.to_int(bad)

    def test_floats_must_be_finite_numbers(self):
        self.assertEqual(conv.to_float("0.5"), 0.5)
        self.assertEqual(conv.to_float(3), 3.0)
        for bad in ["nan", "inf", "x", True, None]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                conv.to_float(bad)

    def test_float_error_does_not_quote_the_value(self):
        with self.assertRaises(ValueError) as caught:
            conv.to_float("secret-value")
        self.assertNotIn("secret", str(caught.exception))

    def test_bools(self):
        self.assertIs(conv.to_bool("True"), True)
        self.assertIs(conv.to_bool("false"), False)
        for bad in ["1", "yes", "", 1]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                conv.to_bool(bad)


def ser(type_text, value, column="col", notes=None):
    return conv.serialize(conv.parse_type(type_text), value, column, {} if notes is None else notes)


class TestSerialize(unittest.TestCase):
    def test_null_for_nullable_and_default_for_the_rest(self):
        self.assertEqual(ser("Nullable(String)", None), NULL)
        self.assertEqual(ser("Nullable(Int64)", None), NULL)
        self.assertEqual(ser("String", None), "")
        self.assertEqual(ser("Array(String)", None), "[]")
        self.assertEqual(ser("Array(Tuple(tag String, value String))", None), "[]")
        self.assertEqual(ser("Map(String, String)", None), "{}")
        self.assertEqual(ser("JSON", None), "{}")

    def test_a_missing_required_number_or_timestamp_is_an_error_not_a_zero(self):
        for type_text in ["Int64", "Int32", "Float32", "Bool", "DateTime64(3, 'UTC')"]:
            with self.assertRaisesRegex(ValueError, "missing", msg=type_text):
                ser(type_text, None)

    def test_bool_is_1_or_0_like_the_generator_writes_it(self):
        self.assertEqual(ser("Nullable(Bool)", "True"), "1")
        self.assertEqual(ser("Bool", "False"), "0")
        self.assertEqual(ser("Nullable(Bool)", True), "1")

    def test_timestamps_by_type_and_name(self):
        self.assertEqual(ser("Nullable(Int64)", "2025-03-04T05:06:07.123456", "x_createdTimestamp"), str(OCCURRED_MS))
        self.assertEqual(ser("Int64", "2025-03-04T05:06:07.123456", "metadata_occurredAt"), str(OCCURRED_MS))
        self.assertEqual(ser("Nullable(Int64)", "42", "photo_upload_offset"), "42")
        self.assertEqual(ser("Nullable(Int64)", "2025-03-04T05:06:07", "x_createdTimestamp"), str(OCCURRED_MS - 123))
        self.assertEqual(ser("Nullable(String)", "Mon 01 Jan", "x_createdAt"), "Mon 01 Jan")
        self.assertEqual(ser("DateTime64(9, 'UTC')", "2024-01-02T03:04:05.5"), "2024-01-02 03:04:05.500000000")

    def test_a_timestamp_column_rejects_a_bare_number(self):
        with self.assertRaisesRegex(ValueError, "ISO"):
            ser("Nullable(Int64)", 12345, "x_createdTimestamp")

    def test_tuple_array_escapes_quotes_backslashes_and_newlines(self):
        cell = ser("Array(Tuple(tag String, value String))", [{"tag": "t", "value": TRICKY}])
        self.assertEqual(cell, "[('t','it\\'s a \"quote\", back\\\\slash\\nand a line')]")

    def test_nested_match_tuples(self):
        t = "Array(Tuple(patientId String, identifiers Array(Tuple(tag String, value String)), matchingScore Float32))"
        cell = ser(t, [{"patientId": "p", "identifiers": [{"tag": "a", "value": "b"}], "matchingScore": 87}])
        self.assertEqual(cell, "[('p',[('a','b')],87.0)]")

    def test_a_missing_tuple_element_takes_the_default_and_is_counted(self):
        t = "Array(Tuple(patientId String, identifiers Array(Tuple(tag String, value String)), matchingScore Float32))"
        notes = {}
        cell = ser(t, [{"patientId": "p"}, {"patientId": "q", "matchingScore": 1}], "m", notes)
        self.assertEqual(cell, "[('p',[],0),('q',[],1.0)]")
        self.assertEqual(notes, {"m": 3})   # p lacks identifiers and score, q lacks identifiers

    def test_map_values_become_text(self):
        cell = ser("Map(String, String)", {"a": "x", "b": 3, "c": {"d": [1, 2]}, "e": True})
        self.assertEqual(cell, "{'a':'x','b':'3','c':'{\"d\":[1,2]}','e':'true'}")

    def test_json_column_is_compact_json(self):
        self.assertEqual(ser("JSON", {"a": [1, 2], "b": "é"}), '{"a":[1,2],"b":"é"}')

    def test_array_of_strings(self):
        self.assertEqual(ser("Array(String)", ["a", "b'c"]), "['a','b\\'c']")
        with self.assertRaisesRegex(ValueError, "JSON array"):
            ser("Array(String)", "not a list")

    def test_string_value_equal_to_the_null_spelling_is_refused(self):
        with self.assertRaisesRegex(ValueError, "NULL spelling"):
            ser("Nullable(String)", NULL)

    def test_a_non_string_in_a_string_column_is_an_error(self):
        with self.assertRaisesRegex(ValueError, "string"):
            ser("Nullable(String)", 5)

    def test_float32_and_int32_from_json_numbers(self):
        self.assertEqual(ser("Nullable(Float32)", 3), "3.0")
        self.assertEqual(ser("Nullable(Int32)", 30), "30")
        with self.assertRaises(ValueError):
            ser("Nullable(Int32)", 1.5)


class TestPlanBuilding(unittest.TestCase):
    def entry(self, source):
        return next(e for e in MAPPING["entries"] if e["source"] == source)

    def plan(self, source, header):
        return conv.build_event_plan(self.entry(source), MAPPING, SCHEMA, header)

    def by_name(self, plan):
        return {name: (index, path) for name, _, index, path in plan.columns}

    def test_metadata_and_variant_columns_match_by_name_ignoring_case_and_underscores(self):
        plan = self.plan("patient_audit_creations", CREATION_HEADER)
        cols = self.by_name(plan)
        self.assertEqual(cols["metadata_eventId"][0], CREATION_HEADER.index("EVENT_ID"))
        self.assertEqual(cols["patientCreated_dateOfBirth"][0], CREATION_HEADER.index("DATE_OF_BIRTH"))
        self.assertEqual(cols["patientCreated_createdTimestamp"][0], CREATION_HEADER.index("CREATED_TIMESTAMP"))
        self.assertEqual(cols["patientCreated_identifiers"], (CREATION_HEADER.index("IDENTIFIERS"), None))

    def test_only_the_variants_own_columns_are_written(self):
        names = [c[0] for c in self.plan("patient_audit_creations", CREATION_HEADER).columns]
        self.assertTrue(all(n.startswith(("metadata_", "patientCreated_")) for n in names), names)

    def test_json_path_from_the_json_column_and_the_remaining_words(self):
        cols = self.by_name(self.plan("activity_verifications", VERIFICATION_HEADER))
        self.assertEqual(cols["verification_match_patientId"], (VERIFICATION_HEADER.index("MATCH"), ["patientId"]))
        self.assertEqual(cols["verification_identifier_tag"], (VERIFICATION_HEADER.index("IDENTIFIER"), ["tag"]))

    def test_nested_json_path_and_a_json_column_named_by_two_words(self):
        cols = self.by_name(self.plan("face_biometric_enrollments", ENROLLMENT_HEADER))
        analysis = ENROLLMENT_HEADER.index("ANALYSIS_RESULT")
        self.assertEqual(cols["enrollment_analysisResult_livenessValidness_brightness"],
                         (analysis, ["livenessValidness", "brightness"]))
        self.assertEqual(cols["enrollment_deviceInfo_frameRate"], (ENROLLMENT_HEADER.index("DEVICE_INFO"), ["frameRate"]))

    def test_whole_json_column_into_one_array_column(self):
        cols = self.by_name(self.plan("activity_identifications", ACTIVITY_HEADER))
        self.assertEqual(cols["identification_matches"], (ACTIVITY_HEADER.index("MATCHES"), None))

    def test_aliases(self):
        consent_header = META_HEADER + ["CONSENT_ID", "FIRST_NAME", "LAST_NAME", "EMAIL", "REQUIRED", "GRANTED",
                                        "CONSENT_VERSION", "CREATED_BY", "CREATED_AT", "CREATED_TIMESTAMP", "LOCATION_ID"]
        cols = self.by_name(self.plan("patient_audit_consent_saves", consent_header))
        self.assertEqual(cols["consentSaved_version"][0], consent_header.index("CONSENT_VERSION"))
        cols = self.by_name(self.plan("configuration_audit", CONFIG_HEADER))
        self.assertEqual(cols["configurationSnapshot_triggredBy"][0], CONFIG_HEADER.index("TRIGGERED_BY"))

    def test_hl7_columns_follow_the_uppercased_snake_names(self):
        cols = self.by_name(self.plan("hl7_outbound_photo_uploads", HL7_HEADER))
        for source, target in [("OUTBOUND_EVENT_ID", "photo_upload_outbound_event_id"),
                               ("OFFSET", "photo_upload_offset"),
                               ("HL7_SENT_TIMESTAMP", "photo_upload_hl7_sent_timestamp")]:
            self.assertEqual(cols[target][0], HL7_HEADER.index(source))

    def test_paravision_aliases_and_flat_columns(self):
        header = META_HEADER + ["QUALITY", "METADATA", "QUALITY_THRESHOLD", "LIVENESS", "LIVENESS_THRESHOLD",
                                "REALNESS", "REALNESS_THRESHOLD", "DEVICE_INFO", "LIVENESS_VALIDNESS", "MASK"]
        plan = self.plan("face_biometric_paravision_face_analyze_results", header)
        cols = self.by_name(plan)
        self.assertEqual(cols["analysisResult_livenessProbability"][0], header.index("LIVENESS"))
        self.assertEqual(cols["analysisResult_metadata"], (header.index("METADATA"), None))
        self.assertEqual(cols["analysisResult_livenessValidness_brightness"],
                         (header.index("LIVENESS_VALIDNESS"), ["brightness"]))
        self.assertIn("MASK", plan.unused_sources)

    def test_columns_with_no_source_and_unused_source_columns_are_reported(self):
        plan = self.plan("patient_audit_creations", [h for h in CREATION_HEADER if h != "RACE"] + ["EXTRA_COLUMN"])
        self.assertEqual(plan.no_source, ["patientCreated_race"])
        self.assertEqual(plan.unused_sources, ["EXTRA_COLUMN"])
        self.assertNotIn("patientCreated_race", [c[0] for c in plan.columns])

    def test_a_missing_metadata_column_is_an_error(self):
        with self.assertRaisesRegex(ConversionError, "required column EVENT_ID is missing"):
            self.plan("patient_audit_creations", [h for h in CREATION_HEADER if h != "EVENT_ID"])

    def test_locations_plan_covers_every_column_but_loaded_at(self):
        plan = conv.build_locations_plan(MAPPING["locations"], SCHEMA, LOCATION_HEADER)
        self.assertEqual({c[0] for c in plan.columns} | {"loaded_at"}, {c["name"] for c in SCHEMA["locations"]})

    def test_every_mapped_entry_names_a_table_and_prefix_that_exist_in_the_schema(self):
        for e in MAPPING["entries"]:
            names = [c["name"] for c in SCHEMA[e["bronze_table"]]]
            self.assertTrue(any(n.startswith(e["prefix"]) for n in names), e["source"])
            for alias in e.get("column_aliases", {}):
                self.assertIn(alias, names)


class TestConvertFiles(Workspace):
    def convert(self, *args):
        write_fixture_extracts(self.input_dir)
        return self.run_main(*exclude_unfixtured_args(), "--idv", *args)

    def test_patient_creation_columns(self):
        self.convert()
        header, rows = read_output(self.out("patient_audit_events__PatientCreation.csv.gz"))
        self.assertEqual(len(rows), 2)
        first, second = rows
        self.assertEqual(first["metadata_occurredAt"], str(OCCURRED_MS))
        self.assertEqual(first["metadata_tenantId"], "tenant-alpha")
        self.assertEqual(first["metadata_actorUserId"], "")
        self.assertEqual(first["metadata_eventName"], "PatientAudit")
        self.assertEqual(first["patientCreated_createdTimestamp"], str(OCCURRED_MS - 123))
        self.assertEqual(second["patientCreated_createdTimestamp"], str(OCCURRED_MS - 123 + 500))
        self.assertEqual(first["patientCreated_createdAt"], "Mon 01 Jan")        # text timestamp passes through
        self.assertEqual(first["patientCreated_dateOfBirth"], "1990-01-02")
        self.assertEqual(first["patientCreated_identifiers"],
                         "[('urn:oid:1.2.3','it\\'s a \"quote\", back\\\\slash\\nand a line'),('mrn','m-1')]")

    def test_empty_cells_are_null_for_nullable_columns_and_defaults_otherwise(self):
        self.convert()
        _, rows = read_output(self.out("patient_audit_events__PatientCreation.csv.gz"))
        second = rows[1]
        self.assertEqual(second["patientCreated_race"], NULL)
        self.assertEqual(second["patientCreated_locationId"], NULL)
        self.assertEqual(second["patientCreated_identifiers"], "[]")
        self.assertEqual(second["metadata_actorUserId"], "")

    def test_null_cells_are_written_unquoted_like_the_generator_writes_them(self):
        self.convert()
        with gzip.open(self.out("patient_audit_events__PatientCreation.csv.gz"), "rt", newline="") as f:
            self.assertIn(",\\N,", f.read())

    def test_activity_matches_array_and_default_score(self):
        self.convert()
        _, rows = read_output(self.out("activity_events__Identification.csv.gz"))
        self.assertEqual(rows[0]["identification_matches"], f"[('{fake_id(601)}',[('t1','v1')],87.0),('{fake_id(602)}',[],0)]")
        self.assertEqual(rows[1]["identification_matches"], "[]")

    def test_activity_match_and_identifier_are_flattened(self):
        self.convert()
        _, rows = read_output(self.out("activity_events__Verification.csv.gz"))
        first, second = rows
        self.assertEqual(first["verification_identifier_tag"], "mrn")
        self.assertEqual(first["verification_identifier_value"], "m-2")
        self.assertEqual(first["verification_match_patientId"], fake_id(601))
        self.assertEqual(first["verification_match_identifiers"], "[('t1','v1')]")
        self.assertEqual(first["verification_match_matchingScore"], "87.0")
        # a JSON null match leaves the match columns NULL, or empty for the array column
        self.assertEqual(second["verification_match_patientId"], NULL)
        self.assertEqual(second["verification_match_matchingScore"], NULL)
        self.assertEqual(second["verification_match_identifiers"], "[]")

    def test_face_device_info_and_analysis_result_are_flattened(self):
        self.convert()
        _, rows = read_output(self.out("face_biometric_events__Enrollment.csv.gz"))
        row = rows[0]
        self.assertEqual(row["enrollment_deviceInfo_frameRate"], "30")
        self.assertEqual(row["enrollment_deviceInfo_deviceName"], "Cam")
        self.assertEqual(row["enrollment_analysisResult_quality"], "0.5")
        self.assertEqual(row["enrollment_analysisResult_qualityThreshold"], "1.0")
        self.assertEqual(row["enrollment_analysisResult_livenessValidness_brightness"], "1.5")
        self.assertEqual(row["enrollment_analysisResult_livenessValidness_livenessIsValid"], "1")
        self.assertEqual(row["enrollment_analysisResult_livenessValidness_livenessFeedback"], "['f1','f2']")
        self.assertEqual(row["enrollment_analysisResult_metadata"],
                         "{'EngineName':'e','Nested':'{\"a\":[1,2]}','Count':'3'}")
        self.assertEqual(row["enrollment_analysisResult_realnessProbability"], NULL)   # absent key
        self.assertEqual(row["enrollment_analysisResult_deviceInfo_width"], NULL)       # absent path

    def test_face_deletion_with_an_empty_authenticator(self):
        self.convert()
        _, rows = read_output(self.out("face_biometric_events__Deletion.csv.gz"))
        self.assertEqual(rows[0]["deletion_authenticatorId"], NULL)
        self.assertEqual(rows[0]["deletion_catalogId"], "cat-1")

    def test_configuration_keeps_custom_settings_only_and_decodes_the_json_string(self):
        self.convert()
        _, rows = read_output(self.out("configuration_audit_events__ConfigurationSnapshot.csv.gz"))
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0]["configurationSnapshot_value"]),
                         {"Settings": {"minimumDataRetentionPeriod": {"Value": 36}}})
        self.assertEqual(rows[0]["configurationSnapshot_triggredBy"], "someone")
        self.assertEqual(rows[0]["configurationSnapshot_triggeredTimestamp"], str(OCCURRED_MS - 123))

    def test_all_config_keeps_every_row(self):
        self.convert("--all-config")
        _, rows = read_output(self.out("configuration_audit_events__ConfigurationSnapshot.csv.gz"))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["configurationSnapshot_triggredBy"], NULL)

    def test_hl7_booleans_and_plain_integers(self):
        self.convert()
        _, rows = read_output(self.out("hl7_outbound_events__PhotoUpload.csv.gz"))
        row = rows[0]
        self.assertEqual((row["photo_upload_errored"], row["photo_upload_processed"]), ("1", "0"))
        self.assertEqual(row["photo_upload_offset"], "42")
        self.assertEqual(row["photo_upload_updated_timestamp"], str(OCCURRED_MS - 123 + 1000))
        self.assertEqual(row["photo_upload_hl7_sent_timestamp"], NULL)

    def test_locations(self):
        self.convert()
        header, rows = read_output(self.out("locations__Location.csv.gz"))
        self.assertNotIn("loaded_at", header)
        first, second = rows
        self.assertEqual(first["created_at"], "2024-01-02 03:04:05.123456789")
        self.assertEqual(first["modified_at"], "2024-02-03 04:05:06.000000000")
        self.assertEqual(first["is_archived"], "1")
        self.assertEqual(first["metadata"], '{"floor":2}')
        self.assertEqual(second["external_id"], NULL)
        self.assertEqual(second["modified_at"], NULL)
        self.assertEqual(second["metadata"], "{}")
        self.assertEqual(second["is_archived"], "0")

    def test_idv_rows(self):
        self.convert()
        header, rows = read_output(self.out("idv_proofing_events_silver_mv__inquiryCompleted.csv.gz"))
        self.assertEqual(header, ["event_type", "metadata_tenantId", "metadata_eventName", "metadata_actionType",
                                  "inquiry_id", "template_type", "env", "completed_at_ts", "occurred_at",
                                  "verification_count"])
        first, second = rows
        self.assertEqual((first["event_type"], first["metadata_eventName"], first["metadata_actionType"]),
                         ("inquiryCompleted", "inquiry:SUCCEEDED", "SUCCEEDED"))
        self.assertEqual(first["verification_count"], "2")
        self.assertEqual(first["completed_at_ts"], "2025-03-04 05:06:07.000")
        self.assertEqual(first["occurred_at"], "2025-03-04 05:06:07.123")
        self.assertEqual((second["completed_at_ts"], second["verification_count"], second["env"]),
                         (NULL, "0", "sandbox"))

    def test_the_idv_file_is_written_only_with_the_flag(self):
        write_fixture_extracts(self.input_dir)
        self.run_main(*exclude_unfixtured_args())
        self.assertFalse(os.path.exists(self.out("idv_proofing_events_silver_mv__inquiryCompleted.csv.gz")))

    def test_one_file_per_variant_named_for_the_loader(self):
        self.convert()
        self.assertEqual(sorted(f for f in os.listdir(self.output_dir) if f.endswith(".csv.gz")), [
            "activity_events__Identification.csv.gz", "activity_events__Verification.csv.gz",
            "configuration_audit_events__ConfigurationSnapshot.csv.gz", "face_biometric_events__Deletion.csv.gz",
            "face_biometric_events__Enrollment.csv.gz", "hl7_outbound_events__PhotoUpload.csv.gz",
            "idv_proofing_events_silver_mv__inquiryCompleted.csv.gz", "locations__Location.csv.gz",
            "patient_audit_events__PatientCreation.csv.gz"])


def exclude_unfixtured_args():
    return ["--exclude", *exclude_unfixtured_sources()]


class TestReporting(Workspace):
    def test_rows_read_filtered_and_written_are_reported_per_file(self):
        write_fixture_extracts(self.input_dir)
        out, _ = self.run_main(*exclude_unfixtured_args())
        report = {os.path.basename(r["path"]): r for r in json.load(open(self.out("conversion-report.json")))}
        config = report["configuration_audit_events__ConfigurationSnapshot.csv.gz"]
        self.assertEqual((config["rows_read"], config["rows_filtered"], config["rows_written"]), (2, 1, 1))
        creation = report["patient_audit_events__PatientCreation.csv.gz"]
        self.assertEqual((creation["rows_read"], creation["rows_filtered"], creation["rows_written"]), (2, 0, 2))
        self.assertIn("patient_audit_events__PatientCreation.csv.gz", out)

    def test_columns_never_populated_and_unused_sources_are_listed(self):
        write_fixture_extracts(self.input_dir)
        out, _ = self.run_main(*exclude_unfixtured_args())
        self.assertIn("patient_audit_events__PatientCreation.csv.gz: empty in every row written: metadata_actorUserId",
                      out)
        self.assertIn("tuple element(s) absent from the JSON", out)

    def test_limit_rows_counts_written_rows(self):
        write_fixture_extracts(self.input_dir)
        self.run_main(*exclude_unfixtured_args(), "--limit-rows", "1")
        report = {os.path.basename(r["path"]): r for r in json.load(open(self.out("conversion-report.json")))}
        creation = report["patient_audit_events__PatientCreation.csv.gz"]
        self.assertEqual((creation["rows_written"], creation["stopped_at_limit"]), (1, True))
        # the configuration filter drops row 2, so the limit stops at the first custom-settings row
        _, rows = read_output(self.out("configuration_audit_events__ConfigurationSnapshot.csv.gz"))
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(read_output(self.out("patient_audit_events__PatientCreation.csv.gz"))[1]), 1)

    def test_jobs_gives_the_same_files_as_a_single_process(self):
        write_fixture_extracts(self.input_dir)
        self.run_main(*exclude_unfixtured_args())
        serial = {f: read_output(self.out(f)) for f in os.listdir(self.output_dir) if f.endswith(".csv.gz")}
        self.output_dir = os.path.join(self._tmp.name, "out-parallel")
        self.run_main(*exclude_unfixtured_args(), "--jobs", "3")
        parallel = {f: read_output(self.out(f)) for f in os.listdir(self.output_dir) if f.endswith(".csv.gz")}
        self.assertEqual(serial, parallel)


# ---- rows of another variant -------------------------------------------------------------------------

CREATION_ONLY_EXCLUDES = [e["source"] for e in MAPPING["entries"] if e["source"] != "patient_audit_creations"]
FOREIGN_ACTION, FOREIGN_EVENT = "ConfigurationSnapshot", "ConfigurationAudit"


def creation_row(n, **overrides):
    return {**meta("PatientCreation", "PatientAudit", n), "PATIENT_ID": fake_id(5000 + n), "CREATED_BY": "c",
            "DATE_OF_BIRTH": "1990-01-02", "CREATED_TIMESTAMP": "2025-03-04T05:06:07", "IDENTIFIERS": "[]",
            **overrides}


def foreign_row(n, action=FOREIGN_ACTION, event=FOREIGN_EVENT, **overrides):
    return {**meta(action, event, n), "PATIENT_ID": fake_id(5000 + n), "CREATED_BY": "c", "IDENTIFIERS": "[]",
            **overrides}


def write_creations_with_foreign_rows(directory, valid=150, foreign=(), extra_valid=()):
    """`valid` creation rows (ids 1..valid), then the foreign rows (a list of dicts), then extra valid rows."""
    rows = [creation_row(n) for n in range(1, valid + 1)] + list(foreign) + list(extra_valid)
    write_csv(directory, "patient_audit_creations", CREATION_HEADER, rows)


class TestOtherVariantRows(Workspace):
    """A row whose ACTION_TYPE is another variant than its file's is skipped, counted and reported, never written."""

    def convert(self, foreign, *args, valid=400, extra_valid=()):
        write_creations_with_foreign_rows(self.input_dir, valid, foreign, extra_valid)
        return self.run_main("--exclude", *CREATION_ONLY_EXCLUDES, "locations", *args)

    def report(self):
        with open(self.out("conversion-report.json"), encoding="utf-8") as f:
            return {os.path.basename(r["path"]): r for r in json.load(f)}["patient_audit_events__PatientCreation.csv.gz"]

    def test_foreign_rows_are_skipped_counted_with_labels_and_not_written(self):
        foreign = [foreign_row(900), foreign_row(901), foreign_row(902, event="OtherEvent")]
        out, _ = self.convert(foreign)
        report = self.report()
        self.assertEqual((report["rows_read"], report["rows_written"], report["rows_other_variant"]), (403, 400, 3))
        self.assertEqual(report["other_variant_breakdown"],
                         {"ConfigurationSnapshot/ConfigurationAudit": 2, "ConfigurationSnapshot/OtherEvent": 1})
        _, rows = read_output(self.out("patient_audit_events__PatientCreation.csv.gz"))
        self.assertEqual(len(rows), 400)
        written_ids = {row["metadata_eventId"] for row in rows}
        self.assertTrue(written_ids.isdisjoint({fake_id(900), fake_id(901), fake_id(902)}))
        self.assertTrue(all(row["metadata_actionType"] == "PatientCreation" for row in rows))

    def test_the_summary_and_the_warning_name_the_file_the_count_and_the_labels(self):
        out, _ = self.convert([foreign_row(900), foreign_row(901), foreign_row(902, event="OtherEvent")])
        self.assertIn("skipped", out.splitlines()[1])                     # a column of the counts table
        self.assertIn("WARNING: rows skipped because their ACTION_TYPE is not the variant of the file", out)
        self.assertIn("patient_audit_events__PatientCreation.csv.gz: 3 rows skipped: "
                      "ConfigurationSnapshot/ConfigurationAudit=2 ConfigurationSnapshot/OtherEvent=1", out)
        self.assertLess(out.index("written"), out.index("WARNING"))       # after the table
        for value in (fake_id(900), "tenant-alpha"):
            self.assertNotIn(value, out)

    def test_nothing_is_said_when_no_row_is_skipped(self):
        out, _ = self.convert([])
        self.assertNotIn("WARNING", out)
        self.assertNotIn("skipped", out)
        self.assertEqual(self.report()["rows_other_variant"], 0)

    def test_the_report_stays_a_list_and_old_keys_are_unchanged(self):
        self.convert([foreign_row(900)])
        with open(self.out("conversion-report.json"), encoding="utf-8") as f:
            data = json.load(f)
        self.assertIsInstance(data, list)
        for key in ("path", "table", "variant", "rows_read", "rows_filtered", "rows_written",
                    "rows_outside_window", "fingerprint"):
            self.assertIn(key, data[0])

    def test_fingerprint_and_written_count_are_those_of_the_file_without_the_foreign_rows(self):
        self.convert([foreign_row(900), foreign_row(901)])
        with_foreign = self.report()
        self.output_dir = os.path.join(self._tmp.name, "out-clean")
        self.convert([])
        clean = self.report()
        self.assertEqual(with_foreign["fingerprint"], clean["fingerprint"])
        self.assertEqual(with_foreign["rows_written"], clean["rows_written"])

    def test_expected_counts_of_the_driver_exclude_them(self):
        import load_snowflake_extract as driver
        self.convert([foreign_row(900), foreign_row(901)])
        with open(self.out("conversion-report.json"), encoding="utf-8") as f:
            report = json.load(f)
        self.assertEqual(driver.expected_rows(report), {"patient_audit_events": 400})

    def test_an_empty_action_type_is_still_an_error_among_foreign_rows(self):
        with self.assertRaises(SystemExit) as caught:
            self.convert([foreign_row(900), foreign_row(901, ACTION_TYPE="")])
        self.assertIn("ACTION_TYPE is empty", str(caught.exception.code))
        self.assertFalse(os.path.exists(self.out("patient_audit_events__PatientCreation.csv.gz")))

    def test_the_guard_fails_above_one_percent_with_counts_labels_and_no_file(self):
        foreign = [foreign_row(900 + i) for i in range(2)]           # 2 of 100 = 2%
        write_creations_with_foreign_rows(self.input_dir, 98, foreign)
        message = self.run_main_expecting_exit("--exclude", *CREATION_ONLY_EXCLUDES, "locations")
        self.assertIn("2 of 100 rows have an ACTION_TYPE other than 'PatientCreation'", message)
        self.assertIn("ConfigurationSnapshot/ConfigurationAudit=2", message)
        self.assertIn("more than the 1% allowed", message)
        self.assertIn("check the Snowflake table before converting", message)
        self.assertNotIn(fake_id(900), message)
        self.assertEqual(os.listdir(self.output_dir), [])             # no final file and no temporary one

    def test_exactly_one_percent_passes(self):
        out, _ = self.convert([foreign_row(900)], valid=99)           # 1 of 100
        self.assertEqual(self.report()["rows_other_variant"], 1)

    def test_a_foreign_row_is_counted_as_other_variant_not_as_filtered_or_outside_the_window(self):
        # one row each of the four fates; the foreign row is both outside the window and would fail the rule
        write_csv(self.input_dir, "configuration_audit", CONFIG_HEADER, [
            *[{**meta("ConfigurationSnapshot", "Configuration", 100 + n), "NAME": "other-settings",
               "VALUE": json.dumps("{}"), "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"} for n in range(150)],
            {**meta("ConfigurationSnapshot", "Configuration", 1), "NAME": "custom-settings",
             "VALUE": json.dumps("{}"), "TRIGGERED_TIMESTAMP": "2025-03-04T05:06:07"},
            {**meta("ConfigurationSnapshot", "Configuration", 2, OCCURRED_AT="2020-01-01T00:00:00"),
             "NAME": "custom-settings", "VALUE": json.dumps("{}"), "TRIGGERED_TIMESTAMP": "2020-01-01T00:00:00"},
            {**meta("PatientUpdate", "PatientAudit", 3, OCCURRED_AT="2020-01-01T00:00:00"),
             "NAME": "other-settings", "VALUE": json.dumps("{}")},
        ])
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "configuration_audit"]
        self.run_main("--exclude", *exclude, "locations", "--from", "2025-03-04 00:00:00",
                      "--until", "2025-03-05 00:00:00")
        with open(self.out("conversion-report.json"), encoding="utf-8") as f:
            report = json.load(f)[0]
        self.assertEqual((report["rows_read"], report["rows_written"], report["rows_filtered"],
                          report["rows_outside_window"], report["rows_other_variant"]), (153, 1, 150, 1, 1))
        self.assertEqual(report["other_variant_breakdown"], {"PatientUpdate/PatientAudit": 1})

    def test_an_outside_window_row_of_the_right_variant_is_still_counted_as_outside(self):
        self.convert([foreign_row(900, OCCURRED_AT="2020-01-01T00:00:00")], "--from", "2025-03-04 00:00:00",
                     extra_valid=[creation_row(800, OCCURRED_AT="2020-01-01T00:00:00")])
        report = self.report()
        self.assertEqual((report["rows_written"], report["rows_outside_window"], report["rows_other_variant"]),
                         (400, 1, 1))

    def test_many_distinct_labels_are_pooled_in_the_report(self):
        foreign = [foreign_row(900 + i, event=f"Event{i}") for i in range(conv.MAX_OTHER_VARIANT_LABELS + 5)]
        self.convert(foreign, valid=5000)
        breakdown = self.report()["other_variant_breakdown"]
        self.assertEqual(len(breakdown), conv.MAX_OTHER_VARIANT_LABELS + 1)
        self.assertEqual(breakdown[conv.OTHER_LABELS], 5)


class TestSelection(Workspace):
    def sources(self, **kwargs):
        chosen = conv.select_tasks(MAPPING, kwargs.get("include", []), kwargs.get("exclude", []), kwargs.get("idv", False))
        return [e["source"] for _, e in chosen]

    def test_default_list(self):
        self.assertEqual(set(self.sources()), {e["source"] for e in MAPPING["entries"] if e["default"]} | {"locations"})

    def test_every_table_in_the_mapping_is_on_by_default(self):
        """All 21 event files and locations are converted without --include; the ones no view reads are
        still Bronze tables, so they are loaded too (the consent saves, the face identifications and
        verifications, the analysis results, the photos and the pre-demographics verifications)."""
        self.assertEqual(set(self.sources()), {e["source"] for e in MAPPING["entries"]} | {"locations"})
        self.assertEqual(len(self.sources()), 22)
        for source in ["patient_audit_consent_saves", "activity_pre_demographics_update_verifications",
                       "face_biometric_identifications", "face_biometric_verifications",
                       "face_biometric_paravision_face_analyze_results", "face_biometric_photos"]:
            self.assertIn(source, self.sources())

    def test_exclude_leaves_a_default_table_out(self):
        self.assertNotIn("patient_audit_consent_saves", self.sources(exclude=["consent_saves"]))

    def test_default_tables_cover_the_ones_the_views_read(self):
        defaults = set(self.sources())
        for source in ["patient_audit_creations", "patient_audit_deletions", "patient_audit_reads", "patient_audit_searches",
                       "patient_audit_updates", "activity_identifications", "activity_verifications",
                       "activity_pre_enroll_identifications", "activity_demographic_identifications",
                       "activity_emergency_searches", "data_import_processing_result", "face_biometric_enrollments",
                       "face_biometric_deletions", "configuration_audit", "hl7_outbound_photo_uploads", "locations"]:
            self.assertIn(source, defaults)

    def test_include_by_short_name_and_by_source_name(self):
        self.assertIn("patient_audit_consent_saves", self.sources(include=["consent_saves"]))
        self.assertIn("face_biometric_photos", self.sources(include=["face_biometric_photos"]))

    def test_include_a_bronze_table_adds_all_its_variants(self):
        self.assertIn("face_biometric_verifications", self.sources(include=["face_biometric_events"]))

    def test_exclude(self):
        self.assertNotIn("configuration_audit", self.sources(exclude=["configuration_audit"]))
        self.assertNotIn("locations", self.sources(exclude=["locations"]))
        self.assertFalse([s for s in self.sources(exclude=["activity_events"]) if s.startswith("activity_")])

    def test_idv_only_with_the_flag(self):
        self.assertNotIn("id_proofing_inquiries", self.sources())
        self.assertIn("id_proofing_inquiries", self.sources(idv=True))

    def test_unknown_names_are_an_error(self):
        with self.assertRaisesRegex(ConversionError, "unknown table name"):
            conv.select_tasks(MAPPING, ["consent_save"], [], False)

    def test_consent_saves_are_converted_by_default_and_left_out_with_exclude(self):
        write_fixture_extracts(self.input_dir)
        write_csv(self.input_dir, "patient_audit_consent_saves", META_HEADER + [
            "CONSENT_ID", "FIRST_NAME", "LAST_NAME", "EMAIL", "REQUIRED", "GRANTED", "CONSENT_VERSION", "CREATED_BY",
            "CREATED_AT", "CREATED_TIMESTAMP", "LOCATION_ID"], [
            {**meta("ConsentSaved", "PatientAudit", 20), "FIRST_NAME": "Fakefirst", "LAST_NAME": "Fakelast",
             "EMAIL": "fake@example.invalid", "REQUIRED": "True", "GRANTED": "False", "CONSENT_VERSION": "v1",
             "CREATED_TIMESTAMP": "2025-03-04T05:06:07"}])
        without_consent = [s for s in exclude_unfixtured_sources() if s != "patient_audit_consent_saves"]
        _, err = self.run_main("--exclude", *without_consent)
        self.assertEqual(err, "")
        _, rows = read_output(self.out("patient_audit_events__ConsentSaved.csv.gz"))
        self.assertEqual((rows[0]["consentSaved_version"], rows[0]["consentSaved_required"],
                          rows[0]["consentSaved_granted"]), ("v1", "1", "0"))
        os.remove(self.out("patient_audit_events__ConsentSaved.csv.gz"))
        self.run_main("--exclude", *without_consent, "consent_saves")
        self.assertFalse(os.path.exists(self.out("patient_audit_events__ConsentSaved.csv.gz")))

    def test_a_missing_extract_is_an_error_that_names_the_way_out(self):
        write_fixture_extracts(self.input_dir)
        message = self.run_main_expecting_exit()
        self.assertIn("not found", message)
        self.assertIn("--exclude", message)

    def test_an_output_directory_inside_the_repository_is_refused(self):
        # both inside this folder and elsewhere in the repository, e.g. next to the other feature
        for inside in (HERE, REPO_ROOT):
            err = io.StringIO()
            with contextlib.redirect_stderr(err), self.assertRaises(SystemExit):
                conv.main(["--input-dir", self.input_dir, "--output-dir", os.path.join(inside, "converted-here")])
            self.assertIn("--output-dir is inside the repository", err.getvalue())
            self.assertFalse(os.path.exists(os.path.join(inside, "converted-here")))

    def test_the_default_output_directory_is_outside_the_repository_and_ignored_anyway(self):
        self.assertFalse(os.path.abspath(conv.DEFAULT_OUTPUT_DIR).startswith(REPO_ROOT + os.sep))
        for path in ["snowflake-bronze-converted/x.csv.gz", "converted/x.csv.gz", "anything__Variant.csv.gz"]:
            result = subprocess.run(["git", "check-ignore", "-q", path], cwd=REPO_ROOT)
            self.assertEqual(result.returncode, 0, path)


class TestFailures(Workspace):
    """Every failure names the file, row and column, shows no value, and leaves no output behind."""

    def convert_creation(self, mutate):
        rows = creation_rows()
        mutate(rows)
        write_csv(self.input_dir, "patient_audit_creations", CREATION_HEADER, rows)
        exclude = [s for s in (e["source"] for e in MAPPING["entries"]) if s != "patient_audit_creations"]
        return self.run_main_expecting_exit("--exclude", *exclude, "locations")

    def assert_nothing_left(self):
        leftovers = [f for f in os.listdir(self.output_dir)] if os.path.isdir(self.output_dir) else []
        self.assertEqual(leftovers, [])

    def test_a_bad_timestamp_names_the_column_and_shows_only_a_mask(self):
        message = self.convert_creation(lambda rows: rows[1].update(CREATED_TIMESTAMP="last-tuesday-zz"))
        self.assertIn("patient_audit_creations row 2", message)
        self.assertIn("CREATED_TIMESTAMP -> Bronze patientCreated_createdTimestamp", message)
        self.assertNotIn("tuesday", message)
        self.assert_nothing_left()

    def test_a_missing_occurred_at_is_an_error_not_a_default(self):
        message = self.convert_creation(lambda rows: rows[0].update(OCCURRED_AT=""))
        self.assertIn("metadata_occurredAt", message)
        self.assertIn("missing", message)
        self.assert_nothing_left()

    def test_invalid_json_names_the_column(self):
        message = self.convert_creation(lambda rows: rows[0].update(IDENTIFIERS="[{not json"))
        self.assertIn("column IDENTIFIERS is not valid JSON", message)
        self.assertNotIn("not json", message)
        self.assert_nothing_left()

    def test_json_of_the_wrong_shape_is_an_error(self):
        message = self.convert_creation(lambda rows: rows[0].update(IDENTIFIERS='{"tag": "x"}'))
        self.assertIn("patientCreated_identifiers", message)
        self.assertIn("JSON array", message)
        self.assert_nothing_left()

    def test_the_wrong_number_of_fields(self):
        write_csv(self.input_dir, "patient_audit_creations", CREATION_HEADER, creation_rows())
        with open(os.path.join(self.input_dir, "patient_audit_creations.csv"), "a") as f:
            f.write("only,three,fields\n")
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "patient_audit_creations"]
        message = self.run_main_expecting_exit("--exclude", *exclude, "locations")
        self.assertIn("3 fields, header has 21", message)
        self.assert_nothing_left()

    def test_a_row_of_another_action_type_in_a_tiny_file_fails_the_share_guard(self):
        message = self.convert_creation(lambda rows: rows[1].update(ACTION_TYPE="SomethingElse"))
        self.assertIn("1 of 2 rows have an ACTION_TYPE other than 'PatientCreation'", message)
        self.assert_nothing_left()

    def test_a_row_with_an_empty_action_type_is_an_error(self):
        message = self.convert_creation(lambda rows: rows[1].update(ACTION_TYPE=""))
        self.assertIn("patient_audit_creations row 2: ACTION_TYPE is empty", message)
        self.assert_nothing_left()

    def test_a_file_that_is_not_utf8(self):
        with open(os.path.join(self.input_dir, "patient_audit_creations.csv"), "wb") as f:
            f.write(b"VERSION\n\xff\xfe\n")
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "patient_audit_creations"]
        message = self.run_main_expecting_exit("--exclude", *exclude, "locations")
        self.assertIn("not valid UTF-8", message)

    def test_an_empty_file(self):
        open(os.path.join(self.input_dir, "patient_audit_creations.csv"), "w").close()
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "patient_audit_creations"]
        self.assertIn("is empty", self.run_main_expecting_exit("--exclude", *exclude, "locations"))

    def test_a_failed_conversion_keeps_the_previous_good_output(self):
        write_csv(self.input_dir, "patient_audit_creations", CREATION_HEADER, creation_rows())
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "patient_audit_creations"]
        self.run_main("--exclude", *exclude, "locations")
        final = self.out("patient_audit_events__PatientCreation.csv.gz")
        before = open(final, "rb").read()
        rows = creation_rows()
        rows[1]["CREATED_TIMESTAMP"] = "bad"
        write_csv(self.input_dir, "patient_audit_creations", CREATION_HEADER, rows)
        self.run_main_expecting_exit("--exclude", *exclude, "locations")
        self.assertEqual(open(final, "rb").read(), before)
        self.assertEqual(sorted(os.listdir(self.output_dir)), ["conversion-report.json",
                                                               "patient_audit_events__PatientCreation.csv.gz"])

    def test_a_successful_run_leaves_no_temporary_files(self):
        write_fixture_extracts(self.input_dir)
        self.run_main(*exclude_unfixtured_args())
        self.assertEqual([f for f in os.listdir(self.output_dir) if f.endswith(".tmp")], [])

    def test_an_unknown_alias_is_an_error(self):
        entry = dict(next(e for e in MAPPING["entries"] if e["source"] == "patient_audit_creations"))
        entry["column_aliases"] = {"patientCreated_noSuchColumn": "RACE"}
        with self.assertRaisesRegex(ConversionError, "alias for unknown Bronze column"):
            conv.build_event_plan(entry, MAPPING, SCHEMA, CREATION_HEADER)


def _round_trip_available():
    try:
        import local_clickhouse
        return local_clickhouse.container_runtime_available()
    except ImportError:
        return False


@unittest.skipUnless(_round_trip_available(), "needs docker (or podman as docker) and the clickhouse-with-goose image")
class TestRoundTrip(Workspace):
    """Convert fabricated extracts, load them with load_clickhouse.py into a throwaway local ClickHouse
    that has the real Bronze tables, and read values back."""

    @classmethod
    def setUpClass(cls):
        import local_clickhouse
        cls.ch = local_clickhouse.LocalClickHouse()
        cls.ch.__enter__()
        try:
            cls.ch.apply_migrations(local_clickhouse.BRONZE_MIGRATIONS)
        except BaseException:
            cls.ch.__exit__(None, None, None)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.ch.__exit__(None, None, None)

    def q(self, sql):
        return [line.split("\t") for line in self.ch.query(sql + " FORMAT TSVRaw").splitlines()]

    def load(self):
        result = subprocess.run([sys.executable, LOADER, "--host", "127.0.0.1",
                                 "--port", str(self.ch.port), "--no-secure", "--user", "default",
                                 "--database", "patient_secure", "--input-dir", self.output_dir],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout[-1500:] + result.stderr[-1500:])

    def test_converted_fixtures_load_and_read_back(self):
        write_fixture_extracts(self.input_dir)
        self.run_main(*exclude_unfixtured_args())
        for table in ["patient_audit_events", "activity_events", "face_biometric_events",
                      "configuration_audit_events", "hl7_outbound_events", "locations"]:
            self.ch.query(f"TRUNCATE TABLE patient_secure.{table}")
        self.load()

        counts = dict((k, int(v)) for k, v in self.q(
            "SELECT concat('pa:', metadata_actionType), count() FROM patient_secure.patient_audit_events GROUP BY 1 "
            "UNION ALL SELECT concat('act:', metadata_actionType), count() FROM patient_secure.activity_events GROUP BY 1 "
            "UNION ALL SELECT concat('face:', metadata_actionType), count() FROM patient_secure.face_biometric_events GROUP BY 1 "
            "UNION ALL SELECT 'config', count() FROM patient_secure.configuration_audit_events "
            "UNION ALL SELECT 'hl7', count() FROM patient_secure.hl7_outbound_events "
            "UNION ALL SELECT 'locations', count() FROM patient_secure.locations"))
        self.assertEqual(counts, {"pa:PatientCreation": 2, "act:Identification": 2, "act:Verification": 2,
                                  "face:Enrollment": 1, "face:Deletion": 1, "config": 1, "hl7": 1, "locations": 2})

        # strings with quotes, backslashes and newlines, an Array(Tuple), NULL against empty, epoch milliseconds
        row = self.q("SELECT metadata_occurredAt, patientCreated_createdTimestamp, patientCreated_race, "
                     "patientCreated_locationId IS NULL, replaceAll(patientCreated_identifiers[1].value, char(10), '<NL>'), "
                     "length(patientCreated_identifiers), patientCreated_createdAt "
                     "FROM patient_secure.patient_audit_events WHERE metadata_eventId = '%s'" % fake_id(1))[0]
        self.assertEqual(row[:3], [str(OCCURRED_MS), str(OCCURRED_MS - 123), "RaceA"])
        self.assertEqual(row[3], "0")
        self.assertEqual(row[4], TRICKY.replace("\n", "<NL>"))
        self.assertEqual(row[5:], ["2", "Mon 01 Jan"])
        row = self.q("SELECT patientCreated_race IS NULL, patientCreated_locationId IS NULL, "
                     "length(patientCreated_identifiers), metadata_actorUserId = '' "
                     "FROM patient_secure.patient_audit_events WHERE metadata_eventId = '%s'" % fake_id(2))[0]
        self.assertEqual(row, ["1", "1", "0", "1"])

        row = self.q("SELECT identification_matches[1].patientId, identification_matches[1].identifiers[1].tag, "
                     "identification_matches[1].matchingScore, length(identification_matches) "
                     "FROM patient_secure.activity_events WHERE metadata_eventId = '%s'" % fake_id(3))[0]
        self.assertEqual(row, [fake_id(601), "t1", "87", "2"])
        row = self.q("SELECT verification_match_patientId, verification_match_matchingScore, "
                     "verification_identifier_value FROM patient_secure.activity_events "
                     "WHERE metadata_eventId = '%s'" % fake_id(5))[0]
        self.assertEqual(row, [fake_id(601), "87", "m-2"])
        row = self.q("SELECT verification_match_patientId IS NULL FROM patient_secure.activity_events "
                     "WHERE metadata_eventId = '%s'" % fake_id(6))[0]
        self.assertEqual(row, ["1"])

        row = self.q("SELECT enrollment_deviceInfo_frameRate, enrollment_analysisResult_quality, "
                     "enrollment_analysisResult_metadata['Count'], enrollment_analysisResult_metadata['Nested'], "
                     "enrollment_analysisResult_livenessValidness_livenessIsValid, "
                     "enrollment_analysisResult_livenessValidness_livenessFeedback "
                     "FROM patient_secure.face_biometric_events WHERE metadata_actionType = 'Enrollment'")[0]
        self.assertEqual(row, ["30", "0.5", "3", '{"a":[1,2]}', "true", "['f1','f2']"])

        row = self.q("SELECT configurationSnapshot_triggeredTimestamp, JSONExtract(configurationSnapshot_value, "
                     "'Settings', 'minimumDataRetentionPeriod', 'Value', 'Nullable(UInt32)') "
                     "FROM patient_secure.configuration_audit_events")[0]
        self.assertEqual(row, [str(OCCURRED_MS - 123), "36"])

        row = self.q("SELECT photo_upload_errored, photo_upload_processed, photo_upload_offset, "
                     "photo_upload_hl7_sent_timestamp IS NULL FROM patient_secure.hl7_outbound_events")[0]
        self.assertEqual(row, ["true", "false", "42", "1"])

        rows = self.q("SELECT tenant_id, external_id IS NULL, is_archived, toString(created_at), "
                      "modified_at IS NULL, toString(metadata) FROM patient_secure.locations ORDER BY id")
        self.assertEqual(rows[0][:5], ["tenant-alpha", "0", "true", "2024-01-02 03:04:05.123456789", "0"])
        self.assertIn("floor", rows[0][5])
        self.assertEqual(rows[1][:5], ["tenant-beta", "1", "false", "2024-01-02 03:04:05.000000000", "1"])

    # ---- rows of another variant ------------------------------------------------------------------------

    def test_foreign_rows_never_reach_the_table_and_the_written_rows_all_load(self):
        write_creations_with_foreign_rows(self.input_dir, 400, [foreign_row(900), foreign_row(901)])
        self.run_main("--exclude", *CREATION_ONLY_EXCLUDES, "locations")
        self.ch.query("TRUNCATE TABLE patient_secure.patient_audit_events")
        self.load()
        self.assertEqual(self.q("SELECT count(), countIf(metadata_actionType != 'PatientCreation'), "
                                f"countIf(metadata_eventId IN ('{fake_id(900)}', '{fake_id(901)}')) "
                                "FROM patient_secure.patient_audit_events"), [["400", "0", "0"]])

    # ---- whitespace around values ----------------------------------------------------------------------

    SPACED_VALUES = [" lead", "trail ", " both ", "   ", "\tx\t", "in  ner", ' quoted, "x" ', "plain"]

    def test_leading_and_trailing_whitespace_survives_the_load_in_string_and_nullable_columns(self):
        rows = [creation_row(n, SERVICE_NAME=value, RACE=value) for n, value in enumerate(self.SPACED_VALUES, 1)]
        rows.append(creation_row(len(rows) + 1, SERVICE_NAME="", RACE=""))
        write_csv(self.input_dir, "patient_audit_creations", CREATION_HEADER, rows)
        self.run_main("--exclude", *CREATION_ONLY_EXCLUDES, "locations")
        self.ch.query("TRUNCATE TABLE patient_secure.patient_audit_events")
        self.load()
        got = self.q("SELECT hex(metadata_serviceName), if(patientCreated_race IS NULL, 'NULL', hex(patientCreated_race)), "
                     "length(metadata_serviceName), patientCreated_createdTimestamp, length(patientCreated_identifiers) "
                     "FROM patient_secure.patient_audit_events ORDER BY metadata_eventId")
        self.assertEqual(len(got), len(self.SPACED_VALUES) + 1)
        for value, row in zip(self.SPACED_VALUES, got):
            self.assertEqual(row[0], value.encode().hex().upper(), repr(value))
            self.assertEqual(row[1], value.encode().hex().upper(), repr(value))
            self.assertEqual(int(row[2]), len(value.encode()))
        self.assertEqual(got[-1][:3], ["", "NULL", "0"])           # an empty cell: '' for String, NULL for Nullable
        self.assertEqual({row[3] for row in got}, {str(OCCURRED_MS - 123)})      # numbers are unaffected
        self.assertEqual({row[4] for row in got}, {"0"})                          # so are arrays

    def test_a_detail_value_with_surrounding_spaces_keeps_them_through_converter_and_loader(self):
        header = META_HEADER + ["FHIR_RESOURCE_ID", "PATIENT_ID", "IDENTIFIERS", "RESULT", "DETAIL", "IMPORT_JOB_ID",
                                "CREATED_TIMESTAMP"]
        detail = "  fabricated detail text  "
        write_csv(self.input_dir, "data_import_processing_result", header, [
            {**meta("DataImportProcessingResult", "DataImport", 1), "RESULT": "Failed", "DETAIL": detail,
             "IDENTIFIERS": "[]", "CREATED_TIMESTAMP": "2025-03-04T05:06:07"},
            {**meta("DataImportProcessingResult", "DataImport", 2), "RESULT": "Failed", "IDENTIFIERS": "[]",
             "CREATED_TIMESTAMP": "2025-03-04T05:06:07"}])
        exclude = [e["source"] for e in MAPPING["entries"] if e["source"] != "data_import_processing_result"]
        self.run_main("--exclude", *exclude, "locations")
        self.ch.query("TRUNCATE TABLE patient_secure.data_import_events")
        self.load()
        got = self.q("SELECT if(dataImportProcessingResult_detail IS NULL, 'NULL', "
                     "concat('[', dataImportProcessingResult_detail, ']')) FROM patient_secure.data_import_events "
                     "ORDER BY metadata_eventId")
        self.assertEqual(got, [["[" + detail + "]"], ["NULL"]])


# ---- files that hold two action types of one variant ------------------------------------------------

class TestAlsoActionTypes(Workspace):
    """Paravision analysis results arrive under two action types and photo rows under two: both are kept, each
    row keeps the ACTION_TYPE it carries, and a third action type is still skipped and counted."""

    PARAVISION_HEADER = META_HEADER + ["QUALITY", "LIVENESS", "REALNESS"]
    PHOTO_HEADER = META_HEADER + ["PATIENT_ID", "PHOTO_ID", "CREATED_BY", "CREATED_TIMESTAMP"]

    def convert_only(self, source, header, rows):
        write_csv(self.input_dir, source, header, rows)
        others = [e["source"] for e in MAPPING["entries"] if e["source"] != source]
        self.run_main("--include", source, "--exclude", *others, "locations")
        table = next(e for e in MAPPING["entries"] if e["source"] == source)
        name = f"{table['bronze_table']}__{table['variant']}.csv.gz"
        _, written = read_output(self.out(name))
        with open(self.out("conversion-report.json"), encoding="utf-8") as f:
            report = {os.path.basename(r["path"]): r for r in json.load(f)}[name]
        return written, report

    def test_paravision_rows_of_both_shapes_are_written_with_their_own_action_type(self):
        rows = ([meta("AnalysisResult", "FaceBiometric", n, QUALITY="0.5", LIVENESS="0.9", REALNESS="0.8") for n in range(1, 8)]
                + [meta("ParavisionFaceAnalyzeResult", "FaceBiometric", n, QUALITY="0.5", LIVENESS="0.9", REALNESS="0.8")
                   for n in range(8, 10)])
        written, report = self.convert_only("face_biometric_paravision_face_analyze_results", self.PARAVISION_HEADER, rows)
        self.assertEqual((report["rows_read"], report["rows_written"], report["rows_other_variant"]), (9, 9, 0))
        self.assertEqual(sorted({r["metadata_actionType"] for r in written}),
                         ["AnalysisResult", "ParavisionFaceAnalyzeResult"])
        self.assertEqual({r["analysisResult_livenessProbability"] for r in written}, {"0.9"})

    def test_photo_rows_with_the_enrollment_update_action_type_are_written(self):
        rows = ([meta("PhotoAdded", "PhotoAdded", n, PATIENT_ID=fake_id(7000 + n), PHOTO_ID=fake_id(8000 + n)) for n in range(1, 9)]
                + [meta("UpdateEnrollmentPhoto", "PhotoAdded", 9, PATIENT_ID=fake_id(7009), PHOTO_ID=fake_id(8009))])
        written, report = self.convert_only("face_biometric_photos", self.PHOTO_HEADER, rows)
        self.assertEqual((report["rows_written"], report["rows_other_variant"]), (9, 0))
        self.assertEqual(sum(r["metadata_actionType"] == "UpdateEnrollmentPhoto" for r in written), 1)

    def test_an_unlisted_action_type_is_still_skipped_and_counted(self):
        rows = ([meta("AnalysisResult", "FaceBiometric", n, LIVENESS="0.9") for n in range(1, 301)]
                + [meta("Identification", "FaceBiometric", 900)])
        written, report = self.convert_only("face_biometric_paravision_face_analyze_results", self.PARAVISION_HEADER, rows)
        self.assertEqual((report["rows_written"], report["rows_other_variant"]), (300, 1))
        self.assertEqual(report["other_variant_breakdown"], {"Identification/FaceBiometric": 1})

    def test_the_share_error_names_every_accepted_action_type(self):
        rows = [meta("Identification", "FaceBiometric", n) for n in range(1, 11)]
        write_csv(self.input_dir, "face_biometric_paravision_face_analyze_results", self.PARAVISION_HEADER, rows)
        others = [e["source"] for e in MAPPING["entries"] if e["source"] != "face_biometric_paravision_face_analyze_results"]
        message = self.run_main_expecting_exit("--include", "face_biometric_paravision_face_analyze_results",
                                               "--exclude", *others, "locations")
        self.assertIn("'AnalysisResult' or 'ParavisionFaceAnalyzeResult'", message)


if __name__ == "__main__":
    unittest.main()
