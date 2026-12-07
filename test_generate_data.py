#!/usr/bin/env python3
"""
Tests for generate_data.py — IPA ClickHouse Gold Layer Data Generator.
"""

import os
import random
import tempfile
import unittest

import json

from generate_data import (
    _METADATA_COLS,
    _PAT_AUDIT_TYPES, _PAT_AUDIT_WEIGHTS,
    _ACTIVITY_TYPES, _ACTIVITY_WEIGHTS,
    _FACE_BIO_TYPES, _FACE_BIO_WEIGHTS,
    _PHOTO_TYPES, _PHOTO_WEIGHTS,
    _TS_MIN_MS, _TS_MAX_MS,
    TABLES, FIXED_ROWS, TABLE_DATABASES, OPT_IN_TABLES, _gen_idv_row,
    _LOCATIONS, _LOCATIONS_PER_TENANT, _TENANTS, _SETTINGS_NAME,
    _PATIENTS, _tenant_of, _patient_of, _workflow_of, _user_of, _authenticator_of,
    _base_ts, _after_or_before, set_entity_pool, _reset_location_seq, set_tenant_prefix,
    _split_sql_values,
    _sql_val_to_csv,
    _validate_generators,
    ch_str,
    rand_ts,
    rand_ts_after,
    write_sql,
    write_gzipped_csv,
    _gen_patient_audit_row,
    _gen_activity_row,
    _gen_data_import_row,
    _gen_face_biometric_row,
    _gen_config_audit_row,
    _gen_photo_row,
    _gen_hl7_row,
    _gen_location_row,
    _arr_id_tuples,
    _arr_act_matches,
    _arr_bio_matches,
    _map_ss,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _check_row(test, name, gen_fn):
    result = gen_fn()
    test.assertIsInstance(result, tuple, f"{name}: result should be a 3-tuple")
    test.assertEqual(len(result), 3, f"{name}: result should be (event_type, cols, values_str)")
    event_type, cols, values_str = result
    test.assertIsInstance(event_type, str, f"{name}: event_type should be a str")
    test.assertIsInstance(cols, tuple, f"{name}: cols should be a tuple")
    test.assertTrue(values_str.startswith("("), f"{name}: values_str should start with (")
    test.assertTrue(values_str.endswith(")"), f"{name}: values_str should end with )")
    fields = _split_sql_values(values_str[1:-1])
    test.assertEqual(len(fields), len(cols),
                     f"{name}: {len(fields)} fields but {len(cols)} cols")
    return event_type, cols, values_str, fields


# ---------------------------------------------------------------------------
# ch_str
# ---------------------------------------------------------------------------

class TestChStr(unittest.TestCase):

    def test_plain(self):
        self.assertEqual(ch_str("hello"), "'hello'")

    def test_empty(self):
        self.assertEqual(ch_str(""), "''")

    def test_escapes_single_quote(self):
        self.assertEqual(ch_str("it's"), "'it''s'")

    def test_multiple_quotes(self):
        self.assertEqual(ch_str("a'b'c"), "'a''b''c'")


# ---------------------------------------------------------------------------
# _split_sql_values
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# rand_ts / rand_ts_after
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# Array / map formatters
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# Generator rows
# ---------------------------------------------------------------------------

class TestPatientAuditRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "patient_audit_events", _gen_patient_audit_row)

    def test_starts_with_metadata_cols(self):
        _, cols, _, _ = _check_row(self, "patient_audit_events", _gen_patient_audit_row)
        self.assertEqual(cols[:9], _METADATA_COLS)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "patient_audit_events", _gen_patient_audit_row)

    def test_event_type_in_known_types(self):
        for _ in range(30):
            event_type, cols, values_str, fields = _check_row(self, "patient_audit_events", _gen_patient_audit_row)
            metadata_eventName_idx = list(cols).index("metadata_eventName")
            raw = fields[metadata_eventName_idx].strip()
            event_type = raw.strip("'")
            self.assertIn(event_type, _PAT_AUDIT_TYPES)

    def test_event_type_frequency_matches_weights(self):
        counts = {t: 0 for t in _PAT_AUDIT_TYPES}
        for _ in range(2000):
            _, cols, _, fields = _check_row(self, "patient_audit_events", _gen_patient_audit_row)
            idx = list(cols).index("metadata_eventName")
            counts[fields[idx].strip().strip("'")] += 1
        total = sum(counts.values())
        total_weight = sum(_PAT_AUDIT_WEIGHTS)
        for t, w in zip(_PAT_AUDIT_TYPES, _PAT_AUDIT_WEIGHTS):
            expected = w / total_weight
            actual = counts[t] / total
            self.assertAlmostEqual(actual, expected, delta=0.05,
                msg=f"{t}: expected ~{expected:.1%}, got {actual:.1%}")


class TestActivityRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "activity_events", _gen_activity_row)

    def test_starts_with_metadata_cols(self):
        _, cols, _, _ = _check_row(self, "activity_events", _gen_activity_row)
        self.assertEqual(cols[:9], _METADATA_COLS)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "activity_events", _gen_activity_row)

    def test_event_type_in_known_types(self):
        for _ in range(30):
            event_type, cols, values_str, fields = _check_row(self, "activity_events", _gen_activity_row)
            idx = list(cols).index("metadata_eventName")
            event_type = fields[idx].strip().strip("'")
            self.assertIn(event_type, _ACTIVITY_TYPES)

    def test_event_type_frequency_matches_weights(self):
        counts = {t: 0 for t in _ACTIVITY_TYPES}
        for _ in range(2000):
            _, cols, _, fields = _check_row(self, "activity_events", _gen_activity_row)
            idx = list(cols).index("metadata_eventName")
            counts[fields[idx].strip().strip("'")] += 1
        total = sum(counts.values())
        total_weight = sum(_ACTIVITY_WEIGHTS)
        for t, w in zip(_ACTIVITY_TYPES, _ACTIVITY_WEIGHTS):
            expected = w / total_weight
            actual = counts[t] / total
            self.assertAlmostEqual(actual, expected, delta=0.05,
                msg=f"{t}: expected ~{expected:.1%}, got {actual:.1%}")


class TestDataImportRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "data_import_events", _gen_data_import_row)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "data_import_events", _gen_data_import_row)

    def test_has_processing_result_cols(self):
        _, cols, _, _ = _check_row(self, "data_import_events", _gen_data_import_row)
        self.assertIn("dataImportProcessingResult_result", cols)
        self.assertIn("dataImportProcessingResult_import_job_id", cols)


class TestFaceBiometricRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "face_biometric_events", _gen_face_biometric_row)

    def test_starts_with_metadata_cols(self):
        _, cols, _, _ = _check_row(self, "face_biometric_events", _gen_face_biometric_row)
        self.assertEqual(cols[:9], _METADATA_COLS)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "face_biometric_events", _gen_face_biometric_row)

    def test_event_type_in_known_types(self):
        for _ in range(30):
            event_type, cols, values_str, fields = _check_row(self, "face_biometric_events", _gen_face_biometric_row)
            idx = list(cols).index("metadata_eventName")
            event_type = fields[idx].strip().strip("'")
            self.assertIn(event_type, _FACE_BIO_TYPES)

    def test_event_type_frequency_matches_weights(self):
        counts = {t: 0 for t in _FACE_BIO_TYPES}
        for _ in range(2000):
            _, cols, _, fields = _check_row(self, "face_biometric_events", _gen_face_biometric_row)
            idx = list(cols).index("metadata_eventName")
            counts[fields[idx].strip().strip("'")] += 1
        total = sum(counts.values())
        total_weight = sum(_FACE_BIO_WEIGHTS)
        for t, w in zip(_FACE_BIO_TYPES, _FACE_BIO_WEIGHTS):
            expected = w / total_weight
            actual = counts[t] / total
            self.assertAlmostEqual(actual, expected, delta=0.05,
                msg=f"{t}: expected ~{expected:.1%}, got {actual:.1%}")


class TestConfigAuditRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "configuration_audit_events", _gen_config_audit_row)

    def test_has_typo_column(self):
        _, cols, _, _ = _check_row(self, "configuration_audit_events", _gen_config_audit_row)
        self.assertIn("configurationSnapshot_triggredBy", cols)
        self.assertNotIn("configurationSnapshot_triggeredBy", cols)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "configuration_audit_events", _gen_config_audit_row)


class TestPhotoRow(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "photo_events", _gen_photo_row)

    def test_starts_with_metadata_cols(self):
        _, cols, _, _ = _check_row(self, "photo_events", _gen_photo_row)
        self.assertEqual(cols[:9], _METADATA_COLS)

    def test_event_type_in_known_types(self):
        for _ in range(30):
            event_type, cols, values_str, fields = _check_row(self, "photo_events", _gen_photo_row)
            idx = list(cols).index("metadata_eventName")
            event_type = fields[idx].strip().strip("'")
            self.assertIn(event_type, _PHOTO_TYPES)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "photo_events", _gen_photo_row)

    def test_event_type_frequency_matches_weights(self):
        counts = {t: 0 for t in _PHOTO_TYPES}
        for _ in range(2000):
            _, cols, _, fields = _check_row(self, "photo_events", _gen_photo_row)
            idx = list(cols).index("metadata_eventName")
            counts[fields[idx].strip().strip("'")] += 1
        total = sum(counts.values())
        total_weight = sum(_PHOTO_WEIGHTS)
        for t, w in zip(_PHOTO_TYPES, _PHOTO_WEIGHTS):
            expected = w / total_weight
            actual = counts[t] / total
            self.assertAlmostEqual(actual, expected, delta=0.05,
                msg=f"{t}: expected ~{expected:.1%}, got {actual:.1%}")


class TestHl7Row(unittest.TestCase):

    def setUp(self):
        random.seed(42)

    def test_returns_correct_structure(self):
        _check_row(self, "hl7_outbound_events", _gen_hl7_row)

    def test_has_photo_upload_cols(self):
        _, cols, _, _ = _check_row(self, "hl7_outbound_events", _gen_hl7_row)
        self.assertIn("photo_upload_outbound_event_id", cols)
        self.assertIn("photo_upload_processed", cols)

    def test_multiple_rows_stable(self):
        for _ in range(20):
            _check_row(self, "hl7_outbound_events", _gen_hl7_row)


# ---------------------------------------------------------------------------
# _validate_generators
# ---------------------------------------------------------------------------

class TestValidateGenerators(unittest.TestCase):

    def test_all_valid(self):
        _validate_generators()  # should not raise


# ---------------------------------------------------------------------------
# write_sql
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# _sql_val_to_csv
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# write_gzipped_csv
# ---------------------------------------------------------------------------

class TestWriteGzippedCsv(unittest.TestCase):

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
        import csv as _csv
        import gzip as _gzip
        gen_fn = TABLES["hl7_outbound_events"]
        with tempfile.TemporaryDirectory() as tmpdir:
            results = write_gzipped_csv("hl7_outbound_events", gen_fn, 10, tmpdir)
            path = results[0][0]
            with _gzip.open(path, "rt", encoding="utf-8") as f:
                reader = _csv.reader(f)
                headers = next(reader)
        self.assertIn("metadata_eventId", headers)
        self.assertIn("photo_upload_outbound_event_id", headers)

    def setUp(self):
        random.seed(42)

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


# ---------------------------------------------------------------------------
# inactive_patients view prerequisites
# ---------------------------------------------------------------------------

def _rows(gen_fn, n):
    """n generated rows as (event_type, {column: raw SQL literal})."""
    out = []
    for _ in range(n):
        event_type, cols, values_str = gen_fn()
        fields = _split_sql_values(values_str[1:-1])
        out.append((event_type, dict(zip(cols, (f.strip() for f in fields)))))
    return out


def _unq(raw):
    return raw.strip("'").replace("''", "'")


class TestInactivePatientsPrerequisites(unittest.TestCase):
    """
    The conditions patient_secure.inactive_patients (00045) needs to return rows.
    Proven against the real views by check_views.py; these tests keep the generator from drifting.
    """

    def setUp(self):
        random.seed(42)
        set_entity_pool(1000)

    def test_most_enrollments_are_source_patient(self):
        """ActiveTenants keeps only source = 'patient' enrollments; without any it is empty
        and the view returns nothing. A minority use another source (Registrar mapping)."""
        sources = [_unq(f["enrollment_source"]) for t, f in _rows(_gen_face_biometric_row, 600) if t == "Enrollment"]
        self.assertGreater(len(sources), 30)
        self.assertGreater(sources.count("patient") / len(sources), 0.7)
        self.assertIn("registrar", sources)

    def test_timestamps_straddle_the_36_month_cutoff(self):
        """Activity older than now() minus 36 months makes a patient inactive."""
        import datetime
        cutoff_ms = int((datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=36 * 30)).timestamp() * 1000)
        self.assertLess(_TS_MIN_MS, cutoff_ms)

    def test_timestamps_reach_2025_for_license_counting(self):
        """00050 counts only enrollments created on or after 2025-01-01."""
        jan_2025_ms = 1_735_689_600_000
        self.assertGreater(_TS_MAX_MS, jan_2025_ms + 365 * 86_400_000)
        late = [int(f["metadata_occurredAt"]) for t, f in _rows(_gen_face_biometric_row, 600) if t == "Enrollment"]
        self.assertTrue(any(ts >= jan_2025_ms for ts in late))
        self.assertTrue(any(ts < jan_2025_ms for ts in late))

    def test_custom_settings_rows_carry_a_retention_value_the_view_can_read(self):
        """configuration_settings_silver (00040) keeps name = 'custom-settings' and reads
        Settings.minimumDataRetentionPeriod.Value."""
        with_value, without_value = 0, 0
        for _t, f in _rows(_gen_config_audit_row, 600):
            if _unq(f["configurationSnapshot_name"]) != _SETTINGS_NAME:
                continue
            parsed = json.loads(_unq(f["configurationSnapshot_value"]))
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
        names = {_unq(f["configurationSnapshot_name"]) for _t, f in _rows(_gen_config_audit_row, 600)}
        self.assertIn(_SETTINGS_NAME, names)
        self.assertNotIn("Settings", names)


class TestCorrelatedEntities(unittest.TestCase):
    """Rows of different tables must be able to meet in the views' joins."""

    def setUp(self):
        random.seed(7)
        set_entity_pool(200)   # small pool: 200 entities, so matches are certain in a few thousand rows

    def tearDown(self):
        set_entity_pool(100_000)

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
            self.assertLess(_base_ts(k), _TS_MAX_MS - 6 * 86_400_000)

    def test_creation_and_preenroll_share_tenant_and_workflow(self):
        """activity_extract arm 1 joins them on (tenant_id, workflow_id)."""
        creations = {(_unq(f["metadata_tenantId"]), _unq(f["metadata_workflowId"]))
                     for t, f in _rows(_gen_patient_audit_row, 3000) if t == "PatientCreation"}
        preenrolls = {(_unq(f["metadata_tenantId"]), _unq(f["metadata_workflowId"]))
                      for t, f in _rows(_gen_activity_row, 3000) if t == "PreEnrollIdentification"}
        joined = {c for c in creations & preenrolls if c[1] != ""}
        self.assertGreater(len(joined), 20)

    def test_some_workflow_ids_are_empty(self):
        """Bronze defaults workflowId to ''; arms 1, 2 and 7 dedup those on event_id."""
        wf = [_unq(f["metadata_workflowId"]) for t, f in _rows(_gen_patient_audit_row, 3000) if t == "PatientCreation"]
        self.assertIn("", wf)
        self.assertLess(wf.count("") / len(wf), 0.15)

    def test_preenroll_has_both_matched_and_unmatched(self):
        """An empty match_patientId means no match (-> 'Success'); a value means a duplicate."""
        matches = [_unq(f["preEnrollIdentification_match_patientId"])
                   for t, f in _rows(_gen_activity_row, 3000) if t == "PreEnrollIdentification"]
        self.assertIn("", matches)
        self.assertTrue(any(m != "" for m in matches))

    def test_deletion_audit_matches_creation_patient(self):
        """audit_extract looks up the original source by (tenant_id, patient_id)."""
        created = {(_unq(f["metadata_tenantId"]), _unq(f["patientCreated_patientId"]))
                   for t, f in _rows(_gen_patient_audit_row, 4000) if t == "PatientCreation"}
        deleted = {(_unq(f["metadata_tenantId"]), _unq(f["patientDeleted_patientId"]))
                   for t, f in _rows(_gen_patient_audit_row, 4000) if t == "PatientDeletion"}
        self.assertGreater(len(created & deleted), 20)

    def test_patient_belongs_to_its_tenant_for_every_event(self):
        index = {p: i for i, p in enumerate(_PATIENTS)}
        for _t, f in _rows(_gen_patient_audit_row, 500):
            for col in ("patientCreated_patientId", "patientRead_patientId", "patientDeleted_patientId"):
                if col in f:
                    k = index[_unq(f[col])]
                    self.assertEqual(_tenant_of(k), _unq(f["metadata_tenantId"]))

    def test_face_deletion_matches_enrollment_keys(self):
        """00050 joins on (tenant, user, authenticator, catalog)."""
        enrolled = {(_unq(f["metadata_tenantId"]), _unq(f["enrollment_userId"]),
                     _unq(f["enrollment_authenticatorId"]), _unq(f["enrollment_catalogId"]))
                    for t, f in _rows(_gen_face_biometric_row, 6000) if t == "Enrollment"}
        deleted = {(_unq(f["metadata_tenantId"]), _unq(f["deletion_userId"]),
                    _unq(f["deletion_authenticatorId"]), _unq(f["deletion_catalogId"]))
                   for t, f in _rows(_gen_face_biometric_row, 6000) if t == "Deletion"}
        self.assertGreater(len(enrolled & deleted), 10)

    def test_some_deletions_precede_their_entity(self):
        """The Snowflake-parity case in 00050: a deletion earlier than its enrollment."""
        before = sum(1 for k in range(2000) if _after_or_before(k) < _base_ts(k))
        self.assertGreater(before, 50)
        self.assertLess(before, 400)

    def test_reenrollment_update_shares_workflow_with_enrollment(self):
        """activity_extract arm 7 joins an Enrollment to a ReEnrollment PatientUpdate on workflow."""
        updates = {(_unq(f["metadata_tenantId"]), _unq(f["metadata_workflowId"]))
                   for t, f in _rows(_gen_patient_audit_row, 8000)
                   if t == "PatientUpdate" and _unq(f["patientUpdated_updatedDemographicType"]) == "ReEnrollment"}
        enrollments = {(_unq(f["metadata_tenantId"]), _unq(f["metadata_workflowId"]))
                       for t, f in _rows(_gen_face_biometric_row, 8000) if t == "Enrollment"}
        self.assertGreater(len({u for u in updates & enrollments if u[1]}), 3)

    def test_patient_update_covers_photo_and_reenrollment(self):
        types = {_unq(f["patientUpdated_updatedDemographicType"])
                 for t, f in _rows(_gen_patient_audit_row, 4000) if t == "PatientUpdate"}
        self.assertTrue({"Photo", "ReEnrollment"} <= types)

    def test_patient_sources_include_the_labels_the_views_map(self):
        sources = {_unq(f["patientCreated_source"]) for t, f in _rows(_gen_patient_audit_row, 3000) if t == "PatientCreation"}
        self.assertTrue({"Data import", "Kiosk", "Remote enrollment", "Account creation", "ID proofing"} <= sources)

    def test_entity_pool_is_bounded(self):
        set_entity_pool(10 ** 9)
        from generate_data import _entity_pool
        self.assertEqual(_entity_pool, len(_PATIENTS))
        set_entity_pool(0)
        from generate_data import _entity_pool as n2
        self.assertEqual(n2, 1)


class TestHl7Flags(unittest.TestCase):
    def setUp(self):
        random.seed(3)
        set_entity_pool(1000)

    def test_unsent_rows_have_null_sent_timestamp(self):
        """00049 counts unsent as isNull(hl7_sent_timestamp) AND NOT processed; 0 is not NULL."""
        rows = [f for _t, f in _rows(_gen_hl7_row, 3000)]
        unprocessed = [f for f in rows if f["photo_upload_processed"] == "0"]
        processed   = [f for f in rows if f["photo_upload_processed"] == "1"]
        self.assertTrue(unprocessed)
        self.assertTrue(all(f["photo_upload_hl7_sent_timestamp"] == "NULL" for f in unprocessed))
        self.assertTrue(all(f["photo_upload_hl7_sent_timestamp"] != "NULL" for f in processed))

    def test_failed_and_unsent_both_occur(self):
        rows = [f for _t, f in _rows(_gen_hl7_row, 3000)]
        self.assertTrue(any(f["photo_upload_errored"] == "1" for f in rows))
        self.assertTrue(any(f["photo_upload_errored"] == "0" and f["photo_upload_processed"] == "0" for f in rows))


class TestIdvProofingEvents(unittest.TestCase):
    """00051 keeps inquiryCompleted rows whose event name and action type agree and that have
    verification_count > 0; 00053 counts env = 'prod' rows by template type."""
    def setUp(self):
        random.seed(11)
        set_entity_pool(1000)

    def _rows(self, n=4000):
        return [f for _t, f in _rows(_gen_idv_row, n)]

    def test_lives_in_icp_idv_and_is_opt_in(self):
        self.assertEqual(TABLE_DATABASES["idv_proofing_events_silver_mv"], "icp_idv")
        self.assertIn("idv_proofing_events_silver_mv", OPT_IN_TABLES)

    def test_finished_inquiries_cover_both_entitlement_template_groups(self):
        finished = [f for f in self._rows()
                    if _unq(f["event_type"]) == "inquiryCompleted"
                    and _unq(f["metadata_eventName"]) == "inquiry:" + _unq(f["metadata_actionType"])
                    and f["verification_count"] != "0" and _unq(f["env"]) == "prod"]
        templates = {_unq(f["template_type"]) for f in finished}
        self.assertTrue({"patient-account", "patient-enroll"} <= templates)
        self.assertTrue({"sspr", "epcs"} <= templates)

    def test_rows_the_predicate_must_exclude_occur(self):
        rows = self._rows()
        self.assertTrue(any(_unq(f["event_type"]) != "inquiryCompleted" for f in rows))
        self.assertTrue(any(f["verification_count"] == "0" for f in rows))
        self.assertTrue(any(_unq(f["env"]) != "prod" for f in rows))
        self.assertTrue(any(f["completed_at_ts"] == "NULL" for f in rows))


class TestLocations(unittest.TestCase):
    def setUp(self):
        _reset_location_seq()
        random.seed(5)

    def test_one_row_per_tenant_and_location_and_unique(self):
        n = FIXED_ROWS["locations"]
        self.assertEqual(n, len(_TENANTS) * _LOCATIONS_PER_TENANT)
        keys = set()
        for event_type, f in _rows(_gen_location_row, n):
            self.assertEqual(event_type, "Location")
            keys.add((_unq(f["tenant_id"]), _unq(f["id"])))
        self.assertEqual(len(keys), n, "(tenant_id, id) must be unique: the join does not dedup")

    def test_location_ids_are_uuids(self):
        import uuid
        for loc in _LOCATIONS[:50]:
            uuid.UUID(loc)

    def test_event_locations_belong_to_the_event_tenant(self):
        """activity_extract joins locations on (tenant_id, location_id) = (tenant_id, id)."""
        owner = {}
        _reset_location_seq()
        for _t, f in _rows(_gen_location_row, FIXED_ROWS["locations"]):
            owner[_unq(f["id"])] = _unq(f["tenant_id"])
        set_entity_pool(1000)
        for _t, f in _rows(_gen_activity_row, 800):
            if "preEnrollIdentification_locationId" in f:
                self.assertEqual(owner[_unq(f["preEnrollIdentification_locationId"])], _unq(f["metadata_tenantId"]))
        for t, f in _rows(_gen_patient_audit_row, 800):
            if t == "PatientCreation":
                self.assertEqual(owner[_unq(f["patientCreated_locationId"])], _unq(f["metadata_tenantId"]))

    def test_metadata_is_valid_json_and_nullable_columns_vary(self):
        rows = [f for _t, f in _rows(_gen_location_row, 200)]
        for f in rows:
            json.loads(_unq(f["metadata"]))
        self.assertTrue(any(f["external_id"] == "NULL" for f in rows))
        self.assertTrue(any(f["modified_at"] == "NULL" for f in rows))
        self.assertTrue(any(f["modified_at"] != "NULL" for f in rows))

    def test_created_at_is_in_the_past_and_ordered_with_modified_at(self):
        for _t, f in _rows(_gen_location_row, FIXED_ROWS["locations"]):
            created = _unq(f["created_at"])
            self.assertTrue("2021-01-01" <= created[:10] < "2026-12-01", created)
            self.assertRegex(created, r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{9}$")
            if f["modified_at"] != "NULL":
                self.assertGreaterEqual(_unq(f["modified_at"]), created)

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
            for _t, f in _rows(gen_fn, 200):
                tenant = _unq(f.get("metadata_tenantId", f.get("tenant_id")))
                self.assertTrue(tenant.startswith("lt1m_"), f"{name}: {tenant}")

    def test_default_prefix_is_unchanged(self):
        set_tenant_prefix("tenant_")
        self.assertEqual(_TENANTS[0], "tenant_0001")

    def test_entities_and_locations_follow_the_new_names(self):
        """Joins key on tenant, so the location slice and the entity tenant must move together."""
        random.seed(12)
        set_tenant_prefix("zz_")
        set_entity_pool(300)
        owner = {_unq(f["id"]): _unq(f["tenant_id"]) for _t, f in _rows(_gen_location_row, FIXED_ROWS["locations"])}
        for t, f in _rows(_gen_patient_audit_row, 600):
            if t == "PatientCreation":
                self.assertEqual(owner[_unq(f["patientCreated_locationId"])], _unq(f["metadata_tenantId"]))

    def test_rejects_unsafe_prefix(self):
        for bad in ("", "a'b", "x" * 21, "ten ant", "a;b"):
            with self.assertRaises(ValueError):
                set_tenant_prefix(bad)


class TestCloudCheckScoping(unittest.TestCase):
    def test_every_view_reference_is_filtered_by_tenant_prefix(self):
        import cloud_check
        cloud_check.PREFIX, cloud_check._PREFIX_GIVEN = "lt1m_", True
        try:
            for _name, sql, _min in cloud_check.CHECKS:
                out = cloud_check.scoped(sql)
                self.assertEqual(out.count("patient_secure."), sql.count("patient_secure."))
                self.assertEqual(out.count("startsWith(tenant_id, 'lt1m_')"), sql.count("patient_secure."), sql)
        finally:
            cloud_check.PREFIX, cloud_check._PREFIX_GIVEN = "tenant_00", False

    def test_no_prefix_leaves_queries_untouched(self):
        import cloud_check
        for _name, sql, _min in cloud_check.CHECKS:
            self.assertEqual(cloud_check.scoped(sql), sql)


if __name__ == "__main__":
    unittest.main()
