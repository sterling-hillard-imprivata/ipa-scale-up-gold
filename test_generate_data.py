#!/usr/bin/env python3
"""Tests for generate_data.py.

Many tests check that generated rows can reach the branches of the patient_secure views. The
migrations are referred to by number; the views they define are:

    00040  configuration_settings_silver   retention period from the custom-settings snapshot
    00044  activity_extract                seven UNION ALL "arms", e.g. arm 1 = enrollment
                                           success, arm 2 = duplicate found, arm 7 = re-enrollment
    00045  inactive_patients               patients with no activity inside the retention period
    00046  audit_extract                   patient audit events, deletions resolved to their creation
    00047  patient_update_history
    00048  imported_data
    00049  hl7_outbound_summary            failed / successful / unsent photo uploads
    00050  face_biometric_enrollment_licenses
    00051  idv_entitlement_inquiries       finished ID-proofing inquiries (reads icp_idv)
    00053  entitlements_usage              counts those inquiries by template type
"""

import ast
import csv
import http.server
import datetime
import gzip
import hashlib
import json
import os
import random
import re
import socket
import subprocess
import threading
import sys
import tempfile
import unittest
import uuid
from typing import NamedTuple

from generator_common import (
    _arr_act_matches, _arr_bio_matches, _arr_id_tuples, _authenticator_of, _base_ts, ch_str,
    DAY_MS, _deletion_ts, _LOCATIONS, _LOCATIONS_PER_TENANT, _map_ss, _METADATA_COLS,
    _patient_of, _PATIENTS, rand_ts, rand_ts_after, set_entity_pool, set_tenant_prefix,
    _SETTINGS_NAME, _tenant_of, _TENANTS, _TS_MAX_MS, _TS_MIN_MS, _workflow_of,
)
from table_generators import (
    _ACTIVITY_MIX, _FACE_BIO_MIX, FIXED_ROWS, _gen_activity_row, _gen_config_audit_row,
    _gen_data_import_row, _gen_face_biometric_row, _gen_hl7_row, _gen_idv_row,
    _gen_location_row, _gen_patient_audit_row, _gen_photo_row, OPT_IN_TABLES, _PAT_AUDIT_MIX,
    _PHOTO_MIX, _reset_location_seq, TABLE_DATABASES, TABLES, apply_profile, clear_profile,
)
import generate_data
import load_clickhouse
from ipa_profile import ProfileError, load_profile
from generate_data import (
    _split_sql_values, _sql_val_to_csv, _validate_generators, write_gzipped_csv, write_sql,
)


JAN_2025_MS = 1_735_689_600_000


class Row(dict):
    """One generated row: column name -> raw SQL literal, plus the row's event type."""

    def __init__(self, event_type, columns):
        super().__init__(columns)
        self.event_type = event_type

    def text(self, col):
        """The column's value with SQL quoting removed."""
        return self[col].strip("'").replace("''", "'")

    def is_null(self, col):
        return self[col] == "NULL"


def generate_rows(gen_fn, n, event_type=None):
    """Call gen_fn n times; keep only rows of event_type when one is given."""
    rows = []
    for _ in range(n):
        row_type, cols, values_str = gen_fn()
        fields = _split_sql_values(values_str[1:-1])
        rows.append(Row(row_type, zip(cols, (f.strip() for f in fields))))
    return [r for r in rows if event_type is None or r.event_type == event_type]


def key_set(rows, *cols):
    """The set of (value, ...) tuples for the given columns, as join keys."""
    return {tuple(r.text(c) for c in cols) for r in rows}


def location_owners():
    """Map location id -> the tenant that owns it."""
    return {r.text("id"): r.text("tenant_id") for r in generate_rows(_gen_location_row, FIXED_ROWS["locations"])}


def _check_row(test, name, gen_fn):
    event_type, cols, values_str = gen_fn()
    test.assertIsInstance(event_type, str, name)
    test.assertIsInstance(cols, tuple, name)
    test.assertTrue(values_str.startswith("(") and values_str.endswith(")"), name)
    fields = _split_sql_values(values_str[1:-1])
    test.assertEqual(len(fields), len(cols), f"{name}: {len(fields)} fields but {len(cols)} cols")
    return event_type, cols, values_str, fields


class SeededTestCase(unittest.TestCase):
    """Seeds the RNG and, when POOL is set, sizes the entity pool and restores it afterwards."""
    SEED = 42
    POOL = None

    def setUp(self):
        random.seed(self.SEED)
        if self.POOL is not None:
            set_entity_pool(self.POOL)
            self.addCleanup(set_entity_pool, 100_000)


class TestChStr(unittest.TestCase):

    def test_plain(self):
        self.assertEqual(ch_str("hello"), "'hello'")

    def test_empty(self):
        self.assertEqual(ch_str(""), "''")

    def test_escapes_single_quote(self):
        self.assertEqual(ch_str("it's"), "'it''s'")

    def test_multiple_quotes(self):
        self.assertEqual(ch_str("a'b'c"), "'a''b''c'")


class TestSplitSqlValues(unittest.TestCase):

    def test_simple(self):
        self.assertEqual(_split_sql_values("'a','b','c'"), ["'a'", "'b'", "'c'"])

    def test_quoted_comma(self):
        self.assertEqual(_split_sql_values("'a,b','c'"), ["'a,b'", "'c'"])

    def test_escaped_quote(self):
        self.assertEqual(_split_sql_values("'it''s',1"), ["'it''s'", "1"])

    def test_array_not_split(self):
        result = _split_sql_values("'x',[('MRN','abc')],1")
        self.assertEqual(len(result), 3)
        self.assertIn("[('MRN','abc')]", result[1])

    def test_nested_array(self):
        inner = "[('pid',[('MRN','123')],0.9500)]"
        result = _split_sql_values(f"'a',{inner},'b'")
        self.assertEqual(len(result), 3)

    def test_map_not_split(self):
        result = _split_sql_values("{'k': 'v'},1")
        self.assertEqual(len(result), 2)
        self.assertIn("{", result[0])

    def test_null(self):
        self.assertEqual(_split_sql_values("NULL,NULL"), ["NULL", "NULL"])

    def test_integer(self):
        self.assertEqual(_split_sql_values("123,456"), ["123", "456"])


class TestTimestamps(unittest.TestCase):

    def test_rand_ts_is_int(self):
        t = rand_ts()
        self.assertIsInstance(t, int)

    def test_rand_ts_in_range(self):
        for _ in range(50):
            t = rand_ts()
            self.assertGreaterEqual(t, _TS_MIN_MS)
            self.assertLessEqual(t, _TS_MAX_MS)

    def test_rand_ts_after_gte(self):
        for _ in range(50):
            t1 = rand_ts()
            t2 = rand_ts_after(t1)
            self.assertGreaterEqual(t2, t1)

    def test_rand_ts_after_is_int(self):
        t = rand_ts_after(rand_ts())
        self.assertIsInstance(t, int)

    def test_rand_ts_after_at_max(self):
        t2 = rand_ts_after(_TS_MAX_MS)
        self.assertEqual(t2, _TS_MAX_MS)


class TestFormatters(unittest.TestCase):

    def test_arr_id_tuples_empty(self):
        self.assertEqual(_arr_id_tuples([]), "[]")

    def test_arr_id_tuples_one(self):
        result = _arr_id_tuples([("MRN", "123")])
        self.assertEqual(result, "[('MRN', '123')]")

    def test_arr_id_tuples_escaping(self):
        result = _arr_id_tuples([("O'Brien", "val")])
        self.assertIn("''", result)

    def test_arr_act_matches_empty(self):
        self.assertEqual(_arr_act_matches([]), "[]")

    def test_arr_act_matches_one(self):
        result = _arr_act_matches([("pid1", [("MRN", "abc")], 0.95)])
        self.assertTrue(result.startswith("["))
        self.assertIn("0.9500", result)
        self.assertIn("MRN", result)

    def test_arr_bio_matches_empty(self):
        self.assertEqual(_arr_bio_matches([]), "[]")

    def test_arr_bio_matches_one(self):
        result = _arr_bio_matches([("u1", "a1", "c1", 0.9)])
        self.assertIn("0.9000", result)

    def test_map_ss_empty(self):
        self.assertEqual(_map_ss({}), "{}")

    def test_map_ss_one_pair(self):
        result = _map_ss({"key": "val"})
        self.assertTrue(result.startswith("{"))
        self.assertIn("'key'", result)
        self.assertIn("'val'", result)


WEIGHTED = [
    ("patient_audit_events", _gen_patient_audit_row, _PAT_AUDIT_MIX),
    ("activity_events", _gen_activity_row, _ACTIVITY_MIX),
    ("face_biometric_events", _gen_face_biometric_row, _FACE_BIO_MIX),
    ("photo_events", _gen_photo_row, _PHOTO_MIX),
]
UNWEIGHTED = [
    ("data_import_events", _gen_data_import_row),
    ("configuration_audit_events", _gen_config_audit_row),
    ("hl7_outbound_events", _gen_hl7_row),
]


def _event_name(cols, fields):
    return fields[list(cols).index("metadata_eventName")].strip().strip("'")


class TestGeneratedRows(SeededTestCase):

    def test_rows_match_their_column_list(self):
        for name, gen_fn in [(n, g) for n, g, *_ in WEIGHTED] + UNWEIGHTED:
            with self.subTest(table=name):
                for _ in range(20):
                    _check_row(self, name, gen_fn)

    def test_weighted_tables_start_with_metadata_cols(self):
        for name, gen_fn, _mix in WEIGHTED:
            with self.subTest(table=name):
                _, cols, _, _ = _check_row(self, name, gen_fn)
                self.assertEqual(cols[:len(_METADATA_COLS)], _METADATA_COLS)

    def test_event_names_follow_the_weights(self):
        for name, gen_fn, mix in WEIGHTED:
            with self.subTest(table=name):
                counts = dict.fromkeys(mix.types, 0)
                for _ in range(2000):
                    _, cols, _, fields = _check_row(self, name, gen_fn)
                    counts[_event_name(cols, fields)] += 1
                for event_type, weight in zip(mix.types, mix.weights):
                    self.assertAlmostEqual(counts[event_type] / 2000, weight / sum(mix.weights),
                                           delta=0.05, msg=event_type)

    def test_data_import_has_processing_result_cols(self):
        _, cols, _, _ = _check_row(self, "data_import_events", _gen_data_import_row)
        self.assertIn("dataImportProcessingResult_result", cols)
        self.assertIn("dataImportProcessingResult_import_job_id", cols)

    def test_config_audit_keeps_the_upstream_triggredBy_spelling(self):
        _, cols, _, _ = _check_row(self, "configuration_audit_events", _gen_config_audit_row)
        self.assertIn("configurationSnapshot_triggredBy", cols)
        self.assertNotIn("configurationSnapshot_triggeredBy", cols)

    def test_hl7_has_photo_upload_cols(self):
        _, cols, _, _ = _check_row(self, "hl7_outbound_events", _gen_hl7_row)
        self.assertIn("photo_upload_outbound_event_id", cols)
        self.assertIn("photo_upload_processed", cols)


class TestValidateGenerators(unittest.TestCase):

    def test_all_valid(self):
        _validate_generators()  # should not raise


class TestWriteSql(unittest.TestCase):

    def _write(self, table_name, rows=50):
        gen_fn = TABLES[table_name]
        with tempfile.TemporaryDirectory() as tmpdir:
            path, elapsed = write_sql(table_name, gen_fn, rows, 10, tmpdir)
            self.assertTrue(os.path.exists(path))
            with open(path) as f:
                content = f.read()
        return content, elapsed

    def test_creates_file(self):
        gen_fn = TABLES["configuration_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            path, _ = write_sql("configuration_audit_events", gen_fn, 10, 5, tmpdir)
            self.assertTrue(os.path.exists(path))

    def test_insert_uses_patient_secure_schema(self):
        content, _ = self._write("configuration_audit_events", rows=10)
        self.assertIn("INSERT INTO patient_secure.configuration_audit_events", content)

    def test_insert_has_col_list(self):
        content, _ = self._write("photo_events", rows=20)
        self.assertIn("metadata_eventId", content)

    def test_insert_has_values(self):
        content, _ = self._write("data_import_events", rows=10)
        self.assertIn("VALUES", content)

    def test_elapsed_is_positive(self):
        _, elapsed = self._write("hl7_outbound_events", rows=10)
        self.assertGreater(elapsed, 0)

    def test_unwritable_output_directory(self):
        gen_fn = TABLES["photo_events"]
        with self.assertRaises((RuntimeError, SystemExit, OSError)):
            write_sql("photo_events", gen_fn, 10, 5, "/nonexistent_dir/subdir")


class TestSqlValToCsv(unittest.TestCase):

    def test_null_becomes_backslash_n(self):
        self.assertEqual(_sql_val_to_csv("NULL"), r"\N")

    def test_quoted_string_unquoted(self):
        self.assertEqual(_sql_val_to_csv("'hello'"), "hello")

    def test_escaped_quote_unescaped(self):
        self.assertEqual(_sql_val_to_csv("'it''s'"), "it's")

    def test_integer_passthrough(self):
        self.assertEqual(_sql_val_to_csv("123"), "123")

    def test_float_passthrough(self):
        self.assertEqual(_sql_val_to_csv("0.9500"), "0.9500")

    def test_array_passthrough(self):
        result = _sql_val_to_csv("[('MRN','abc')]")
        self.assertTrue(result.startswith("["))

    def test_empty_string_col(self):
        self.assertEqual(_sql_val_to_csv("''"), "")


class TestWriteGzippedCsv(SeededTestCase):

    def test_creates_csv_gz_files(self):
        gen_fn = TABLES["configuration_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("configuration_audit_events", gen_fn, 50, tmpdir)
        self.assertTrue(len(results) > 0)
        for path, count, elapsed in results:
            self.assertTrue(path.endswith(".csv.gz"))
            self.assertGreater(count, 0)
            self.assertGreater(elapsed, 0)

    def test_file_names_contain_table_and_event_type(self):
        gen_fn = TABLES["configuration_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("configuration_audit_events", gen_fn, 20, tmpdir)
        for path, _, _ in results:
            fname = os.path.basename(path)
            self.assertTrue(fname.startswith("configuration_audit_events__"))

    def test_row_counts_sum_to_requested(self):
        gen_fn = TABLES["photo_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("photo_events", gen_fn, 100, tmpdir)
        total = sum(count for _, count, _ in results)
        self.assertEqual(total, 100)

    def test_csv_has_correct_headers(self):
        gen_fn = TABLES["hl7_outbound_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("hl7_outbound_events", gen_fn, 10, tmpdir)
            path = results[0][0]
            with gzip.open(path, "rt", encoding="utf-8") as f:
                reader = csv.reader(f)
                headers = next(reader)
        self.assertIn("metadata_eventId", headers)
        self.assertIn("photo_upload_outbound_event_id", headers)

    def test_multi_event_type_table_creates_multiple_files(self):
        # 2000 rows ensures ConsentSaved (0.5% weight, ~10 expected) is reliably present
        gen_fn = TABLES["patient_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("patient_audit_events", gen_fn, 2000, tmpdir)
        self.assertGreater(len(results), 1)

    def test_rows_zero_produces_no_files(self):
        gen_fn = TABLES["patient_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("patient_audit_events", gen_fn, 0, tmpdir)
        self.assertEqual(results, [])

    def test_single_row_produces_one_file(self):
        gen_fn = TABLES["hl7_outbound_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("hl7_outbound_events", gen_fn, 1, tmpdir)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0][1], 1)

    def test_batch_size_larger_than_rows_sql(self):
        gen_fn = TABLES["patient_audit_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            path, _ = write_sql("patient_audit_events", gen_fn, 10, 10_000, tmpdir)
            self.assertTrue(os.path.exists(path))


class TestInactivePatientsPrerequisites(SeededTestCase):
    """
    The data inactive_patients needs in order to return rows. local_check.py proves this against
    the real views; these tests catch the generator drifting before that run.
    """
    POOL = 1000

    def test_most_enrollments_are_source_patient(self):
        """inactive_patients only considers tenants with a source = 'patient' enrollment, so
        most enrollments must have that source. A minority use 'registrar', which exercises the
        Registrar mapping."""
        enrollments = generate_rows(_gen_face_biometric_row, 600, "Enrollment")
        sources = [r.text("enrollment_source") for r in enrollments]
        self.assertGreater(len(sources), 30)
        self.assertGreater(sources.count("patient") / len(sources), 0.7)
        self.assertIn("registrar", sources)

    def test_timestamps_straddle_the_36_month_cutoff(self):
        """A patient is inactive once their last activity is older than 36 months, so generated
        timestamps must start before that cutoff."""
        cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=36 * 30)
        self.assertLess(_TS_MIN_MS, int(cutoff.timestamp() * 1000))

    def test_timestamps_reach_2025_for_license_counting(self):
        """face_biometric_enrollment_licenses counts only enrollments from 2025-01-01 on, so
        generated enrollments must fall on both sides of that date."""
        self.assertGreater(_TS_MAX_MS, JAN_2025_MS + 365 * DAY_MS)
        enrollments = generate_rows(_gen_face_biometric_row, 600, "Enrollment")
        occurred = [int(r["metadata_occurredAt"]) for r in enrollments]
        self.assertTrue(any(ts >= JAN_2025_MS for ts in occurred))
        self.assertTrue(any(ts < JAN_2025_MS for ts in occurred))

    def test_custom_settings_rows_carry_a_retention_value_the_view_can_read(self):
        """configuration_settings_silver reads Settings.minimumDataRetentionPeriod.Value from
        'custom-settings' snapshots. Some snapshots must have it and some must not."""
        with_value, without_value = 0, 0
        for row in generate_rows(_gen_config_audit_row, 600):
            if row.text("configurationSnapshot_name") != _SETTINGS_NAME:
                continue
            parsed = json.loads(row.text("configurationSnapshot_value"))
            self.assertIn("Settings", parsed)
            retention = parsed["Settings"].get("minimumDataRetentionPeriod")
            if retention is None:
                without_value += 1
            else:
                with_value += 1
                self.assertIsInstance(retention["Value"], int)
                self.assertGreater(retention["Value"], 0)
        self.assertGreater(with_value, 0)
        self.assertGreater(without_value, 0, "some snapshots must lack a value (36-month default path)")

    def test_old_settings_name_is_gone(self):
        names = {r.text("configurationSnapshot_name") for r in generate_rows(_gen_config_audit_row, 600)}
        self.assertIn(_SETTINGS_NAME, names)
        self.assertNotIn("Settings", names)


class TestCorrelatedEntities(SeededTestCase):
    """Rows of different tables must be able to meet in the views' joins."""
    SEED = 7
    POOL = 200  # small pool, so matches are certain within a few thousand rows

    def test_entity_helpers_are_deterministic_and_tenant_consistent(self):
        for k in (0, 1, 49, 50, 199_999):
            self.assertEqual(_workflow_of(k), _workflow_of(k))
            self.assertEqual(_tenant_of(k), _tenant_of(k + len(_TENANTS)))
            self.assertEqual(_patient_of(k), _patient_of(k + len(_PATIENTS)))
        self.assertNotEqual(_workflow_of(1), _workflow_of(2))
        self.assertNotEqual(_authenticator_of(1), _authenticator_of(2))
        self.assertEqual(len(_PATIENTS) % len(_TENANTS), 0, "patient and tenant must stay paired for any k")

    def test_base_ts_in_range_with_headroom(self):
        for k in range(0, 200_000, 997):
            self.assertGreaterEqual(_base_ts(k), _TS_MIN_MS)
            self.assertLess(_base_ts(k), _TS_MAX_MS - 6 * DAY_MS)

    def test_creation_and_preenroll_share_tenant_and_workflow(self):
        """activity_extract (arm 1) joins a PatientCreation to a PreEnrollIdentification on
        (tenant_id, workflow_id)."""
        keys = ("metadata_tenantId", "metadata_workflowId")
        creations = key_set(generate_rows(_gen_patient_audit_row, 3000, "PatientCreation"), *keys)
        preenrolls = key_set(generate_rows(_gen_activity_row, 3000, "PreEnrollIdentification"), *keys)
        joined = {k for k in creations & preenrolls if k[1] != ""}
        self.assertGreater(len(joined), 20)

    def test_some_workflow_ids_are_empty(self):
        """The source data leaves workflowId empty on some events. activity_extract (arms 1, 2
        and 7) can't join those, so it deduplicates them by event_id; keep a few to cover that."""
        creations = generate_rows(_gen_patient_audit_row, 3000, "PatientCreation")
        workflow_ids = [r.text("metadata_workflowId") for r in creations]
        self.assertIn("", workflow_ids)
        self.assertLess(workflow_ids.count("") / len(workflow_ids), 0.15)

    def test_preenroll_has_both_matched_and_unmatched(self):
        """An empty match_patientId means no match (enrollment 'Success'); a value means a
        duplicate was found."""
        preenrolls = generate_rows(_gen_activity_row, 3000, "PreEnrollIdentification")
        matches = [r.text("preEnrollIdentification_match_patientId") for r in preenrolls]
        self.assertIn("", matches)
        self.assertTrue(any(m != "" for m in matches))

    def test_deletion_audit_matches_creation_patient(self):
        """audit_extract gives a PatientDeletion the source of the patient's PatientCreation, found
        by (tenant_id, patient_id)."""
        created = key_set(generate_rows(_gen_patient_audit_row, 4000, "PatientCreation"),
                          "metadata_tenantId", "patientCreated_patientId")
        deleted = key_set(generate_rows(_gen_patient_audit_row, 4000, "PatientDeletion"),
                          "metadata_tenantId", "patientDeleted_patientId")
        self.assertGreater(len(created & deleted), 20)

    def test_patient_belongs_to_its_tenant_for_every_event(self):
        index = {p: i for i, p in enumerate(_PATIENTS)}
        for row in generate_rows(_gen_patient_audit_row, 500):
            for col in ("patientCreated_patientId", "patientRead_patientId", "patientDeleted_patientId"):
                if col in row:
                    self.assertEqual(_tenant_of(index[row.text(col)]), row.text("metadata_tenantId"))

    def test_face_deletion_matches_enrollment_keys(self):
        """face_biometric_enrollment_licenses matches a deletion to its enrollment on
        (tenant, user, authenticator, catalog)."""
        enrolled = key_set(generate_rows(_gen_face_biometric_row, 6000, "Enrollment"),
                           "metadata_tenantId", "enrollment_userId",
                           "enrollment_authenticatorId", "enrollment_catalogId")
        deleted = key_set(generate_rows(_gen_face_biometric_row, 6000, "Deletion"),
                          "metadata_tenantId", "deletion_userId",
                          "deletion_authenticatorId", "deletion_catalogId")
        self.assertGreater(len(enrolled & deleted), 10)

    def test_some_deletions_precede_their_entity(self):
        """face_biometric_enrollment_licenses keeps a deletion dated before its enrollment, as the
        Snowflake version did, so the generator must produce some."""
        before = sum(1 for k in range(2000) if _deletion_ts(k) < _base_ts(k))
        self.assertGreater(before, 50)
        self.assertLess(before, 400)

    def test_reenrollment_update_shares_workflow_with_enrollment(self):
        """activity_extract (arm 7) joins an Enrollment to a ReEnrollment PatientUpdate on
        (tenant_id, workflow_id)."""
        keys = ("metadata_tenantId", "metadata_workflowId")
        updates = [r for r in generate_rows(_gen_patient_audit_row, 8000, "PatientUpdate")
                   if r.text("patientUpdated_updatedDemographicType") == "ReEnrollment"]
        enrollments = generate_rows(_gen_face_biometric_row, 8000, "Enrollment")
        joined = {k for k in key_set(updates, *keys) & key_set(enrollments, *keys) if k[1]}
        self.assertGreater(len(joined), 3)

    def test_patient_update_covers_photo_and_reenrollment(self):
        updates = generate_rows(_gen_patient_audit_row, 4000, "PatientUpdate")
        types = {r.text("patientUpdated_updatedDemographicType") for r in updates}
        self.assertTrue({"Photo", "ReEnrollment"} <= types)

    def test_patient_sources_include_the_labels_the_views_map(self):
        creations = generate_rows(_gen_patient_audit_row, 3000, "PatientCreation")
        sources = {r.text("patientCreated_source") for r in creations}
        self.assertTrue({"Data import", "Kiosk", "Remote enrollment", "Account creation", "ID proofing"} <= sources)

    def test_entity_pool_is_bounded(self):
        set_entity_pool(10 ** 9)
        from generator_common import _entity_pool
        self.assertEqual(_entity_pool, len(_PATIENTS))
        set_entity_pool(0)
        from generator_common import _entity_pool as n2
        self.assertEqual(n2, 1)


class TestHl7Flags(SeededTestCase):
    SEED = 3
    POOL = 1000

    def test_unsent_rows_have_null_sent_timestamp(self):
        """hl7_outbound_summary counts a photo as unsent when its sent timestamp is NULL and it is
        not processed. A timestamp of 0 would not count, so it must be NULL."""
        rows = generate_rows(_gen_hl7_row, 3000)
        unprocessed = [r for r in rows if r["photo_upload_processed"] == "0"]
        processed = [r for r in rows if r["photo_upload_processed"] == "1"]
        self.assertTrue(unprocessed)
        self.assertTrue(all(r.is_null("photo_upload_hl7_sent_timestamp") for r in unprocessed))
        self.assertFalse(any(r.is_null("photo_upload_hl7_sent_timestamp") for r in processed))

    def test_failed_and_unsent_both_occur(self):
        rows = generate_rows(_gen_hl7_row, 3000)
        self.assertTrue(any(r["photo_upload_errored"] == "1" for r in rows))
        self.assertTrue(any(r["photo_upload_errored"] == "0" and r["photo_upload_processed"] == "0" for r in rows))


class TestIdvProofingEvents(SeededTestCase):
    """idv_entitlement_inquiries keeps inquiryCompleted rows whose event name and action type
    agree and that have verification_count > 0; entitlements_usage then counts the env = 'prod'
    ones by template type."""
    SEED = 11
    POOL = 1000

    def test_lives_in_icp_idv_and_is_opt_in(self):
        self.assertEqual(TABLE_DATABASES["idv_proofing_events_silver_mv"], "icp_idv")
        self.assertIn("idv_proofing_events_silver_mv", OPT_IN_TABLES)

    def test_finished_inquiries_cover_both_entitlement_template_groups(self):
        finished = [r for r in generate_rows(_gen_idv_row, 4000)
                    if r.text("event_type") == "inquiryCompleted"
                    and r.text("metadata_eventName") == "inquiry:" + r.text("metadata_actionType")
                    and r["verification_count"] != "0"
                    and r.text("env") == "prod"]
        templates = {r.text("template_type") for r in finished}
        self.assertTrue({"patient-account", "patient-enroll"} <= templates)
        self.assertTrue({"sspr", "epcs"} <= templates)

    def test_rows_the_predicate_must_exclude_occur(self):
        rows = generate_rows(_gen_idv_row, 4000)
        self.assertTrue(any(r.text("event_type") != "inquiryCompleted" for r in rows))
        self.assertTrue(any(r["verification_count"] == "0" for r in rows))
        self.assertTrue(any(r.text("env") != "prod" for r in rows))
        self.assertTrue(any(r.is_null("completed_at_ts") for r in rows))


class TestLocations(unittest.TestCase):
    def setUp(self):
        _reset_location_seq()
        random.seed(5)

    def test_one_row_per_tenant_and_location_and_unique(self):
        n = FIXED_ROWS["locations"]
        self.assertEqual(n, len(_TENANTS) * _LOCATIONS_PER_TENANT)
        rows = generate_rows(_gen_location_row, n)
        self.assertEqual({r.event_type for r in rows}, {"Location"})
        self.assertEqual(len(key_set(rows, "tenant_id", "id")), n,
                         "(tenant_id, id) must be unique: the join does not dedup")

    def test_location_ids_are_uuids(self):
        for loc in _LOCATIONS[:50]:
            uuid.UUID(loc)

    def test_event_locations_belong_to_the_event_tenant(self):
        """activity_extract looks up location_name by joining (tenant_id, location_id) to the
        locations table's (tenant_id, id), so an event must use a location its tenant owns."""
        _reset_location_seq()
        owner = location_owners()
        set_entity_pool(1000)
        for row in generate_rows(_gen_activity_row, 800):
            if "preEnrollIdentification_locationId" in row:
                self.assertEqual(owner[row.text("preEnrollIdentification_locationId")], row.text("metadata_tenantId"))
        for row in generate_rows(_gen_patient_audit_row, 800, "PatientCreation"):
            self.assertEqual(owner[row.text("patientCreated_locationId")], row.text("metadata_tenantId"))

    def test_metadata_is_valid_json_and_nullable_columns_vary(self):
        rows = generate_rows(_gen_location_row, 200)
        for row in rows:
            json.loads(row.text("metadata"))
        self.assertTrue(any(r.is_null("external_id") for r in rows))
        self.assertTrue(any(r.is_null("modified_at") for r in rows))
        self.assertFalse(all(r.is_null("modified_at") for r in rows))

    def test_created_at_is_in_the_past_and_ordered_with_modified_at(self):
        for row in generate_rows(_gen_location_row, FIXED_ROWS["locations"]):
            created = row.text("created_at")
            self.assertTrue("2021-01-01" <= created[:10] < "2026-12-01", created)
            self.assertRegex(created, r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{9}$")
            if not row.is_null("modified_at"):
                self.assertGreaterEqual(row.text("modified_at"), created)

    def test_registered_with_fixed_row_count(self):
        self.assertIn("locations", TABLES)
        self.assertIn("locations", FIXED_ROWS)


class TestTenantPrefix(unittest.TestCase):
    def tearDown(self):
        set_tenant_prefix("tenant_")
        set_entity_pool(100_000)

    def test_prefix_renames_every_tenant_in_every_table(self):
        random.seed(11)
        set_tenant_prefix("lt1m_")
        set_entity_pool(500)
        self.assertEqual(_TENANTS[0], "lt1m_0001")
        self.assertEqual(_TENANTS[-1], "lt1m_0050")
        for name, gen_fn in TABLES.items():
            _reset_location_seq()
            for row in generate_rows(gen_fn, 200):
                tenant = row.text("metadata_tenantId" if "metadata_tenantId" in row else "tenant_id")
                self.assertTrue(tenant.startswith("lt1m_"), f"{name}: {tenant}")

    def test_default_prefix_is_unchanged(self):
        set_tenant_prefix("tenant_")
        self.assertEqual(_TENANTS[0], "tenant_0001")

    def test_entities_and_locations_follow_the_new_names(self):
        """Joins key on tenant, so the location slice and the entity tenant must move together."""
        random.seed(12)
        set_tenant_prefix("zz_")
        set_entity_pool(300)
        owner = location_owners()
        for row in generate_rows(_gen_patient_audit_row, 600, "PatientCreation"):
            self.assertEqual(owner[row.text("patientCreated_locationId")], row.text("metadata_tenantId"))

    def test_rejects_unsafe_prefix(self):
        for bad in ("", "a'b", "x" * 21, "ten ant", "a;b"):
            with self.assertRaises(ValueError):
                set_tenant_prefix(bad)


_UUID = r"'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'"


class ColumnRule(NamedTuple):
    """Columns whose name matches `columns` must hold a value that matches `value`."""
    holds: str
    columns: re.Pattern
    value: re.Pattern

    @classmethod
    def of(cls, holds, columns, value):
        return cls(holds, re.compile(columns), re.compile(value))


# A builder returns its values in the order of its columns tuple, and only the count is checked
# elsewhere, so a value in the wrong column would pass. These rules catch a value that doesn't
# look like what its column's name says it should.
COLUMN_RULES = [
    ColumnRule.of("an ISO timestamp", r"(createdAt|readAt|searchedAt|deletedAt)$",
                  r"'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ'"),
    ColumnRule.of("epoch milliseconds", r"(occurredAt|Timestamp|_timestamp)$", r"\d{13}|NULL"),
    ColumnRule.of("a uuid", r"((?<!match_)patientId|eventId|locationId|consentId|photoId|fhirResourceId"
                            r"|import_job_id|outbound_event_id|patient_id|inquiry_id|authenticatorId"
                            r"|catalogId)$", _UUID),
    ColumnRule.of("a uuid, or empty when unset", r"(workflowId|match_patientId)$", rf"{_UUID}|''"),
    ColumnRule.of("a user id", r"(enrollment_userId|deletion_userId|verification_userId|match_userId)$",
                  r"'user_\d{6}'"),
    ColumnRule.of("a match score", r"matchingScore$", r"\d\.\d{4}"),
    ColumnRule.of("an array", r"(identifiers|matches|patientIds|demographicTypes)$", r"\[.*\]"),
    ColumnRule.of("a 0/1 flag", r"(isEncrypted|required|granted|errored|processed|is_archived)$", r"[01]"),
    ColumnRule.of("a date", r"dateOfBirth$", r"'\d{4}-\d\d-\d\d'"),
]


class TestColumnValues(SeededTestCase):
    POOL = 1000

    def setUp(self):
        super().setUp()
        self.rows_by_table = {}
        for table, gen_fn in TABLES.items():
            _reset_location_seq()
            self.rows_by_table[table] = generate_rows(gen_fn, 400)

    def cells(self, rule):
        """(table.column, raw value) for every cell whose column the rule applies to."""
        return [(f"{table}.{col}", value)
                for table, rows in self.rows_by_table.items()
                for row in rows
                for col, value in row.items()
                if rule.columns.search(col)]

    def test_values_look_like_their_column_names(self):
        for rule in COLUMN_RULES:
            with self.subTest(holds=rule.holds):
                for column, value in self.cells(rule):
                    self.assertRegex(value, f"^(?:{rule.value.pattern})$", f"{column} should be {rule.holds}")

    def test_every_rule_applies_to_some_column(self):
        for rule in COLUMN_RULES:
            with self.subTest(holds=rule.holds):
                self.assertTrue(self.cells(rule), "no column matches, so this rule checks nothing")


class TestCloudCheckScoping(unittest.TestCase):
    def test_every_view_reference_is_filtered_by_tenant_prefix(self):
        import cloud_check
        for check in cloud_check.CHECKS:
            out = cloud_check.scoped(check.sql, "lt1m_")
            self.assertEqual(out.count("patient_secure."), check.sql.count("patient_secure."))
            self.assertEqual(out.count("startsWith(tenant_id, 'lt1m_')"),
                             check.sql.count("patient_secure."), check.sql)

    def test_no_prefix_leaves_queries_untouched(self):
        import cloud_check
        for check in cloud_check.CHECKS:
            self.assertEqual(cloud_check.scoped(check.sql, None), check.sql)


# ---------------------------------------------------------------------------
# Profile mode
# ---------------------------------------------------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
PROFILE_PATH = os.path.join(HERE, "snowflake_profile.json")

# SHA-256 prefix of repr() of 300 rows per table at seed 123 and an entity pool of 1000, from the
# generators before profile mode existed. Built-in output must not move when profile mode is off;
# update these only when the built-in distributions are changed on purpose.
LEGACY_DIGESTS = {
    "patient_audit_events": "f08be6d39495edb3",
    "activity_events": "475a7baa9ebd93ee",
    "data_import_events": "e913547b636b26d9",
    "face_biometric_events": "1020cdef69bbb207",
    "configuration_audit_events": "977c0d672344824a",
    "photo_events": "b0bca4b97aba337e",
    "hl7_outbound_events": "7f3f252252a7420b",
    "locations": "1320ed63af820365",
    "idv_proofing_events_silver_mv": "e8cc2cc702a28f8f",
}


def profile_data():
    with open(PROFILE_PATH) as f:
        return json.load(f)


class TestLegacyOutputUnchanged(unittest.TestCase):
    def tearDown(self):
        set_entity_pool(100_000)

    def test_built_in_rows_match_the_pre_profile_digests(self):
        set_entity_pool(1000)
        random.seed(123)
        for name, gen_fn in TABLES.items():
            _reset_location_seq()
            digest = hashlib.sha256()
            for _ in range(300):
                digest.update(repr(gen_fn()).encode())
            self.assertEqual(digest.hexdigest()[:16], LEGACY_DIGESTS[name], name)

    def test_clearing_a_profile_restores_the_built_in_output(self):
        apply_profile(PROFILE_PATH, "tenant_")
        clear_profile("tenant_")
        self.test_built_in_rows_match_the_pre_profile_digests()
        self.assertEqual(len(_TENANTS), 50)
        self.assertEqual(FIXED_ROWS["locations"], 50 * _LOCATIONS_PER_TENANT)


class TestProfileLoading(unittest.TestCase):
    def write(self, mutate):
        data = profile_data()
        mutate(data)
        tmp = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        self.addCleanup(os.remove, tmp.name)
        json.dump(data, tmp)
        tmp.close()
        return tmp.name

    def test_committed_profile_loads(self):
        load_profile(PROFILE_PATH)

    def test_missing_file_is_an_error(self):
        with self.assertRaisesRegex(ProfileError, "not found"):
            load_profile("/nonexistent/profile.json")

    def test_not_json_is_an_error(self):
        tmp = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
        self.addCleanup(os.remove, tmp.name)
        tmp.write("{not json")
        tmp.close()
        with self.assertRaisesRegex(ProfileError, "cannot read profile"):
            load_profile(tmp.name)

    def test_missing_key_names_the_key(self):
        path = self.write(lambda d: d["rates"]["patient_audit_deletions"].pop("empty_workflow"))
        with self.assertRaisesRegex(ProfileError, r"missing 'rates\.patient_audit_deletions\.empty_workflow'"):
            load_profile(path)

    def test_wrong_version_is_an_error(self):
        path = self.write(lambda d: d.update(profile_version=99))
        with self.assertRaisesRegex(ProfileError, "version 99"):
            load_profile(path)

    def test_empty_distribution_is_an_error(self):
        path = self.write(lambda d: d["categories"].update(patient_creation_sex={}))
        with self.assertRaisesRegex(ProfileError, "patient_creation_sex"):
            load_profile(path)

    def test_failed_apply_leaves_the_built_in_pools(self):
        path = self.write(lambda d: d["shapes"].pop("identifiers_count"))
        with self.assertRaises(ProfileError):
            apply_profile(path, "tenant_")
        self.assertEqual(len(_TENANTS), 50)
        self.assertEqual(FIXED_ROWS["locations"], 50 * _LOCATIONS_PER_TENANT)

    def test_committed_profile_holds_no_emails_or_ids(self):
        with open(PROFILE_PATH) as f:
            text = f.read()
        self.assertIsNone(re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text), "email address in profile")
        self.assertIsNone(re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", text),
                          "uuid in profile")

    def test_cli_rejects_a_missing_profile_and_a_lone_end_date(self):
        script = os.path.join(HERE, "generate_data.py")
        out = subprocess.run([sys.executable, script, "--profile", "/nonexistent.json", "--rows", "1"],
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 2)
        self.assertIn("not found", out.stderr)
        out = subprocess.run([sys.executable, script, "--end-date", "2025-01-01", "--rows", "1"],
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 2)
        self.assertIn("--end-date only applies with --profile", out.stderr)


class ProfileCase(SeededTestCase):
    """Applies the committed profile for the test and restores the built-in pools afterwards."""
    POOL = 2000
    END_DATE = None

    def setUp(self):
        super().setUp()
        self.profile = apply_profile(PROFILE_PATH, "tenant_", self.END_DATE)
        self.addCleanup(clear_profile, "tenant_")
        self.real = profile_data()


class TestProfileShape(ProfileCase):
    N = 12000

    def test_tenants_follow_the_profile_concentration(self):
        self.assertEqual(len(_TENANTS), self.profile.tenant_count)
        self.assertEqual(_TENANTS[0], "tenant_0001")
        rows = generate_rows(_gen_patient_audit_row, self.N)
        counts = {}
        for r in rows:
            counts[r.text("metadata_tenantId")] = counts.get(r.text("metadata_tenantId"), 0) + 1
        top = max(counts.values()) / len(rows)
        self.assertAlmostEqual(top, self.profile.tenant_weights[0], delta=0.04)
        top10 = sum(sorted(counts.values())[-10:]) / len(rows)
        self.assertAlmostEqual(top10, sum(self.profile.tenant_weights[:10]), delta=0.04)

    def test_event_mixes_sum_to_one_and_follow_the_profile(self):
        for mix in (_ACTIVITY_MIX, _PAT_AUDIT_MIX):
            self.assertAlmostEqual(sum(mix.weights), 1.0, places=6)
        weights = dict(zip(_PAT_AUDIT_MIX.types, _PAT_AUDIT_MIX.weights))
        self.assertGreater(weights["PatientRead"], 0.3)
        # Event types the profile lacks keep their built-in share.
        self.assertAlmostEqual(weights["ConsentSaved"], 0.5 / sum(_PAT_AUDIT_MIX.initial.values()), places=6)
        activity = dict(zip(_ACTIVITY_MIX.types, _ACTIVITY_MIX.weights))
        self.assertAlmostEqual(activity["WorkflowStarted"], 16.9 / sum(_ACTIVITY_MIX.initial.values()), places=6)

    def test_every_generator_still_returns_one_value_per_column(self):
        _validate_generators()

    def test_deletions_mostly_have_no_workflow(self):
        rows = generate_rows(_gen_patient_audit_row, self.N, "PatientDeletion")
        empty = sum(1 for r in rows if r.text("metadata_workflowId") == "") / len(rows)
        self.assertAlmostEqual(empty, self.real["rates"]["patient_audit_deletions"]["empty_workflow"], delta=0.05)

    def test_workflow_rates_differ_by_table(self):
        creations = generate_rows(_gen_patient_audit_row, self.N, "PatientCreation")
        empty = sum(1 for r in creations if r.text("metadata_workflowId") == "") / len(creations)
        self.assertAlmostEqual(empty, self.real["rates"]["patient_audit_creations"]["empty_workflow"], delta=0.03)

    def test_most_events_carry_no_location(self):
        rows = generate_rows(_gen_patient_audit_row, self.N, "PatientCreation")
        null = sum(1 for r in rows if r.is_null("patientCreated_locationId")) / len(rows)
        self.assertAlmostEqual(null, self.real["rates"]["patient_audit_creations"]["null_location"], delta=0.05)
        reads = generate_rows(_gen_patient_audit_row, self.N, "PatientRead")
        self.assertTrue(all(r.is_null("patientRead_locationId") for r in reads))

    def test_event_locations_belong_to_the_event_tenant(self):
        _reset_location_seq()
        owner = {r.text("id"): r.text("tenant_id")
                 for r in generate_rows(_gen_location_row, FIXED_ROWS["locations"])}
        seen = 0
        for row in generate_rows(_gen_patient_audit_row, self.N, "PatientCreation"):
            if not row.is_null("patientCreated_locationId"):
                seen += 1
                self.assertEqual(owner[row.text("patientCreated_locationId")], row.text("metadata_tenantId"))
        self.assertGreater(seen, 0)

    def test_locations_table_follows_the_profile(self):
        self.assertEqual(FIXED_ROWS["locations"], len(_LOCATIONS))
        _reset_location_seq()
        rows = generate_rows(_gen_location_row, FIXED_ROWS["locations"])
        keys = [(r.text("tenant_id"), r.text("id")) for r in rows]
        self.assertEqual(len(set(keys)), len(keys), "(tenant_id, id) must be unique")
        self.assertEqual(len({k[0] for k in keys}), self.real["locations"]["tenants_with_locations"])
        archived = sum(1 for r in rows if r["is_archived"] == "1") / len(rows)
        self.assertAlmostEqual(archived, self.real["locations"]["archived_share"], delta=0.02)
        per_tenant = {}
        for tenant, _ in keys:
            per_tenant[tenant] = per_tenant.get(tenant, 0) + 1
        self.assertLessEqual(max(per_tenant.values()), 2000)
        start = datetime.datetime.fromtimestamp(self.profile.window_start_ms / 1000, datetime.timezone.utc)
        for r in rows[:300]:
            self.assertTrue(r.text("created_at")[:10] >= start.strftime("%Y-%m-%d"))

    def test_deletions_never_precede_their_creation(self):
        created = {}
        deletions = []
        for r in generate_rows(_gen_patient_audit_row, self.N):
            if r.event_type == "PatientCreation":
                created[(r.text("metadata_tenantId"), r.text("patientCreated_patientId"))] = int(r["metadata_occurredAt"])
            elif r.event_type == "PatientDeletion":
                deletions.append(r)
        pairs = [(int(d["metadata_occurredAt"]), created[key]) for d in deletions
                 if (key := (d.text("metadata_tenantId"), d.text("patientDeleted_patientId"))) in created]
        self.assertGreater(len(pairs), 100)
        self.assertEqual(sum(1 for deleted, made in pairs if deleted < made), 0)
        same_day = sum(1 for deleted, made in pairs if deleted - made <= DAY_MS) / len(pairs)
        self.assertGreater(same_day, 0.4)     # the real median delay is zero days

    def test_timestamps_stay_inside_the_profile_timeline(self):
        lo, hi = self.profile.window_start_ms, self.profile.window_end_ms
        for gen_fn in (_gen_patient_audit_row, _gen_activity_row, _gen_data_import_row, _gen_face_biometric_row):
            for r in generate_rows(gen_fn, 1500):
                self.assertTrue(lo <= int(r["metadata_occurredAt"]) <= hi, gen_fn.__name__)
        self.assertEqual(datetime.datetime.fromtimestamp(lo / 1000, datetime.timezone.utc).strftime("%Y-%m-%d"),
                         self.real["time"]["occurred_at_min"][:10])

    def test_category_vocabularies_follow_the_profile(self):
        creations = generate_rows(_gen_patient_audit_row, self.N, "PatientCreation")
        sources = {r.text("patientCreated_source") for r in creations}
        self.assertIn("registrar", sources)
        self.assertNotIn("Registrar", sources)       # real casing is kept
        registrar = sum(1 for r in creations if r.text("patientCreated_source") == "registrar") / len(creations)
        self.assertAlmostEqual(registrar, self.real["categories"]["patient_creation_source"]["registrar"], delta=0.05)
        updates = generate_rows(_gen_patient_audit_row, self.N, "PatientUpdate")
        types = {r.text("patientUpdated_updatedDemographicType") for r in updates}
        self.assertTrue({"Photo", "ReEnrollment", "Surname"} <= types)
        self.assertFalse(any(t.startswith("<") for t in types), types)

    def test_identifiers_use_oid_tags_and_some_are_empty(self):
        reads = generate_rows(_gen_patient_audit_row, self.N, "PatientRead")
        empty = sum(1 for r in reads if r["patientRead_identifiers"] == "[]")
        self.assertGreater(empty, 0)
        tagged = [r["patientRead_identifiers"] for r in reads if r["patientRead_identifiers"] != "[]"]
        tags = self.real["shapes"]["identifier_tag"]
        expected_oid = tags["oid"] / (tags["oid"] + tags["uuid"] + tags["other"])
        pairs = sum(t.count("), (") + 1 for t in tagged)
        self.assertAlmostEqual(sum(t.count("urn:oid:") for t in tagged) / pairs, expected_oid, delta=0.05)

    def test_imports_are_almost_all_patient_not_found(self):
        rows = generate_rows(_gen_data_import_row, 4000)
        nf = sum(1 for r in rows if r.text("dataImportProcessingResult_result") == "patient-not-found") / len(rows)
        self.assertAlmostEqual(nf, self.real["categories"]["data_import_result"]["patient-not-found"], delta=0.02)
        null = sum(1 for r in rows if r.is_null("dataImportProcessingResult_patientId")) / len(rows)
        self.assertGreater(null, 0.98)

    def test_face_enrollments_have_clinician_and_null_sources(self):
        rows = generate_rows(_gen_face_biometric_row, self.N, "Enrollment")
        sources = {r.text("enrollment_source") if not r.is_null("enrollment_source") else None for r in rows}
        self.assertTrue({"patient", "clinician", None} <= sources, sources)
        self.assertTrue(any(r.is_null("enrollment_authenticatorId") for r in rows))

    def test_message_metadata_follows_the_real_events(self):
        for gen_fn, event_type, table in (
                (_gen_patient_audit_row, "PatientCreation", "patient_audit_creations"),
                (_gen_activity_row, "Verification", "activity_verifications"),
                (_gen_face_biometric_row, "Enrollment", "face_biometric_enrollments")):
            rows = generate_rows(gen_fn, 4000, event_type)
            real = self.real["metadata"][table]
            allowed = {(c[0], c[1], c[2]) for c in real["combos"]}
            seen = {(r.text("metadata_version"), r.text("metadata_eventName"), r.text("metadata_serviceName"))
                    for r in rows}
            self.assertTrue(seen <= allowed, (table, seen - allowed))
            self.assertNotIn(("1", event_type, "patient-audit-service"), seen)
            self.assertTrue(all(r.text("metadata_actionType") == event_type for r in rows))
            empty_actor = sum(1 for r in rows if r.text("metadata_actorUserId") == "") / len(rows)
            self.assertAlmostEqual(empty_actor, real["actor_user_id_null"], delta=0.03, msg=table)

    def test_variants_without_a_real_counterpart_keep_the_built_in_metadata(self):
        rows = generate_rows(_gen_activity_row, 3000, "WorkflowStarted")
        self.assertTrue(rows)
        self.assertEqual({r.text("metadata_version") for r in rows}, {"1"})
        self.assertEqual({r.text("metadata_serviceName") for r in rows}, {"activity-service"})

    def test_nullable_columns_are_empty_at_the_real_rates(self):
        for gen_fn, event_type, table, column, bronze in (
                (_gen_face_biometric_row, "Deletion", "face_biometric_deletions", "created_by", "deletion_createdBy"),
                (_gen_face_biometric_row, "Verification", "face_biometric_verifications", "created_at",
                 "verification_createdAt"),
                (_gen_patient_audit_row, "PatientSearch", "patient_audit_searches", "searched_at",
                 "patientSearched_searchedAt"),
                (_gen_patient_audit_row, "PatientUpdate", "patient_audit_updates", "old_value",
                 "patientUpdated_oldValue")):
            rows = generate_rows(gen_fn, self.N * 2, event_type)
            real = self.real["null_rates"][table][column]
            got = sum(1 for r in rows if r.is_null(bronze)) / len(rows)
            self.assertAlmostEqual(got, real, delta=0.04, msg=f"{table}.{column}")

    def test_keys_the_views_join_on_are_never_nulled(self):
        rows = generate_rows(_gen_patient_audit_row, self.N, "PatientCreation")
        for col in ("metadata_eventId", "metadata_tenantId", "patientCreated_patientId"):
            self.assertFalse(any(r.is_null(col) for r in rows), col)

    def test_face_workflows_are_empty_at_each_tables_real_rate(self):
        rows = generate_rows(_gen_face_biometric_row, self.N * 2, "Deletion")
        empty = sum(1 for r in rows if r.text("metadata_workflowId") == "") / len(rows)
        self.assertAlmostEqual(empty, self.real["rates"]["face_biometric_deletions"]["empty_workflow"], delta=0.04)

    def test_face_analysis_results_carry_a_real_model_document(self):
        rows = generate_rows(_gen_face_biometric_row, self.N, "AnalysisResult")
        self.assertTrue(rows)
        documents = [json.loads(label) for label in self.real["categories"]["face_analysis_metadata"]]
        for r in rows[:200]:
            self.assertIn(ast.literal_eval(r["analysisResult_metadata"]), documents)

    def test_metadata_table_lists_agree_between_builder_and_generator(self):
        import profile_snowflake
        from ipa_profile import METADATA_TABLES
        self.assertEqual(tuple(profile_snowflake._METADATA_TABLES), tuple(METADATA_TABLES))

    def test_idv_rows_use_the_profile_vocabulary(self):
        rows = generate_rows(_gen_idv_row, 3000)
        self.assertGreater(sum(1 for r in rows if r.text("env") == "sandbox") / len(rows), 0.95)


class TestProfileEndDate(ProfileCase):
    END_DATE = datetime.date(2025, 6, 30)

    def test_timeline_ends_on_the_requested_day(self):
        hi = self.profile.window_end_ms
        self.assertEqual(datetime.datetime.fromtimestamp(hi / 1000, datetime.timezone.utc).strftime("%Y-%m-%d"),
                         "2025-06-30")
        for r in generate_rows(_gen_patient_audit_row, 3000):
            self.assertLessEqual(int(r["metadata_occurredAt"]), hi)

    def test_end_date_before_the_start_is_an_error(self):
        clear_profile("tenant_")
        with self.assertRaisesRegex(ProfileError, "not after its start"):
            apply_profile(PROFILE_PATH, "tenant_", datetime.date(2023, 1, 1))
        self.assertEqual(len(_TENANTS), 50)


# ---------------------------------------------------------------------------
# load_clickhouse: request timeout, resume, accurate progress
# ---------------------------------------------------------------------------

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

    def test_the_partition_limit_matches_the_generators(self):
        self.assertEqual(load_clickhouse._MAX_PARTITIONS_PER_INSERT, generate_data.MAX_PARTITIONS_PER_INSERT)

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
