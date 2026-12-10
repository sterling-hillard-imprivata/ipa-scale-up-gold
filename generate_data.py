#!/usr/bin/env python3
"""
IPA ClickHouse Gold Layer Data Generator

Generates synthetic INSERT SQL for load testing the 7 IPA Bronze tables, plus the
patient_secure.locations reference table that the gold views join. Bypasses Kafka
entirely — output SQL can be loaded directly into ClickHouse.

Rows are correlated across tables (see "Correlated entities"): the gold views
(activity_extract, inactive_patients, audit_extract, face_biometric_enrollment_licenses,
...) join events by tenant, workflow, patient and authenticator, so independently random
rows would leave them near-empty. Check the result with check_views.py.

All tables live in the patient_secure schema. Each table has 9 shared
metadata_* columns plus event-type-specific column groups. Each INSERT
covers rows of a single event type so only the relevant column group is
named; other columns get their schema DEFAULT values.

Usage:
    python generate_data.py                           # 1M rows/table, ./sql-output/
    python generate_data.py --rows 100000             # quick test
    python generate_data.py --rows 5000000 --batch-size 10000
    python generate_data.py --tables patient_audit_events activity_events
    python generate_data.py --rows-map hl7_outbound_events=8000000 patient_audit_events=3000000
"""

import argparse
import csv
import datetime
import gzip
import itertools
import os
import random
import re
import sys
import time
import uuid

# ---------------------------------------------------------------------------
# Shared fake data pools
# ---------------------------------------------------------------------------

# Seed 42 chosen arbitrarily for pool generation stability; it governs the
# 200k patient UUIDs and other pre-built pools. Row-level randomness is
# re-seeded in main() via --seed so generation runs are independently
# reproducible without touching this constant.
random.seed(42)

DAY_MS = 86_400_000
MONTH_MS = 30 * DAY_MS

# Multiplier that spreads consecutive integers across a 96-bit range (2^64 / golden ratio).
# Used to turn an index into a UUID that looks random but is the same on every run.
_SPREAD = 0x9E3779B97F4A7C15

# Top 32 bits of the UUIDs made by _derived_uuid(). Each kind of id gets its own number so
# a workflow id can never equal an authenticator id derived from the same k.
_NS_LOCATION = 0x10C
_NS_WORKFLOW = 1
_NS_AUTHENTICATOR = 2
_NS_CATALOG = 3
_NS_INQUIRY = 4


def _derived_uuid(namespace: int, n: int) -> str:
    """A UUID that depends only on (namespace, n)."""
    return str(uuid.UUID(int=(namespace << 96) | (n * _SPREAD % (1 << 96))))


_TENANTS   = [f"tenant_{i:04d}" for i in range(1, 51)]
# Location ids are UUID text, as in patient_secure.locations (00035). Each tenant
# owns a fixed slice Yes of 40, so an event's location_id resolves in the locations
# join of activity_extract (tenant_id, location_id) = (tenant_id, id).
_LOCATIONS_PER_TENANT = 40
_LOCATIONS = [_derived_uuid(_NS_LOCATION, i) for i in range(len(_TENANTS) * _LOCATIONS_PER_TENANT)]
_TENANT_IDX = {t: i for i, t in enumerate(_TENANTS)}


def set_tenant_prefix(prefix: str) -> None:
    """Rename the 50 tenants to <prefix>0001 .. <prefix>0050, in place (every helper reads the
    same lists). Lets a load sit beside earlier generated data and be scoped, or removed, by
    its own prefix."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", prefix):
        raise ValueError(f"tenant prefix must be 1-20 of [A-Za-z0-9_-], got {prefix!r}")
    _TENANTS[:] = [f"{prefix}{i:04d}" for i in range(1, 51)]
    _TENANT_IDX.clear()
    _TENANT_IDX.update({t: i for i, t in enumerate(_TENANTS)})
_USERS     = [f"user_{i:06d}" for i in range(1, 50001)]
_PATIENTS  = [str(uuid.UUID(int=random.getrandbits(128))) for _ in range(200_000)]

_IDENTIFIER_TAGS  = ["MRN", "SSN_LAST4", "DOB_HASH", "FINGERPRINT_ID", "EXTERNAL_ID"]
_ASSURANCE_LEVELS = ["LOW", "MEDIUM", "HIGH"]
_SEXES            = ["M", "F", "U"]
_SOURCES          = ["IPA", "EHR", "PORTAL", "KIOSK", "MOBILE"]
# Source labels that activity_extract and audit_extract map explicitly (00044, 00046);
# anything else passes through as created_by. 'ID proofing' is deliberately not masked.
_PATIENT_SOURCES  = ["Data import", "Account creation", "Account access", "Remote enrollment",
                     "Kiosk", "ID proofing", "Registrar"]
_CONFIG_ACTIONS   = ["CREATE", "UPDATE", "DELETE", "READ"]
# configuration_settings_silver (00040) keeps only name = 'custom-settings' and reads
# Settings.minimumDataRetentionPeriod.Value from the JSON value; inactive_patients (00045)
# falls back to 36 months for any tenant without one.
_SETTINGS_NAME    = "custom-settings"
_CONFIG_NAMES     = [
    "face_matching_threshold", "liveness_threshold", "consent_version",
    "session_timeout_minutes", "max_enrollment_attempts",
    "biometric_enabled", "photo_quality_minimum",
    _SETTINGS_NAME,
]
_RETENTION_MONTHS = [12, 24, 36, 48, 60]
_IMPORT_RESULTS   = ["SUCCESS", "PARTIAL_SUCCESS", "FAILED", "DUPLICATE"]
_DEMOGRAPHIC_TYPES = ["FIRST_NAME", "LAST_NAME", "DATE_OF_BIRTH", "SEX", "MRN"]
# PatientUpdate.updatedDemographicType: 'Photo' becomes event_type 'PhotoUpdate' in
# audit_extract (00046); 'ReEnrollment' feeds activity_extract arm 7 (00044).
_UPDATE_DEMOGRAPHIC_TYPES   = _DEMOGRAPHIC_TYPES + ["Photo", "ReEnrollment"]
_UPDATE_DEMOGRAPHIC_WEIGHTS = [15.0, 15.0, 10.0, 10.0, 10.0, 25.0, 15.0]
_DEVICE_NAMES     = ["iPad Pro", "iPad Air", "Samsung Galaxy Tab", "Surface Pro"]
_WORKFLOWS        = ["ENROLL", "VERIFY", "IDENTIFY", "EMERGENCY", "SERVICE_DESK"]
_FIRST_NAMES      = ["James", "Mary", "John", "Patricia", "Robert", "Jennifer"]
_LAST_NAMES       = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia"]

# ---------------------------------------------------------------------------
# Timestamp helpers
# ---------------------------------------------------------------------------

_TS_MIN_MS = 1_609_459_200_000  # 2021-01-01T00:00:00Z in ms
_TS_MAX_MS = 1_796_083_200_000  # 2026-12-01T00:00:00Z in ms
_TS_SPREAD = 2_654_435_761  # 2^32 / golden ratio: scatters consecutive k across the range
# Range spans 2021 to 2026-12. Two views need both ends of it:
#   - inactive_patients (00045): activity older than now() minus 36 months (about Dec 2023)
#     makes a patient inactive, so events must predate that.
#   - face_biometric_enrollment_licenses (00050): counts only enrollments created on or
#     after 2025-01-01, so events must also postdate that.


def rand_ts() -> int:
    return random.randint(_TS_MIN_MS, _TS_MAX_MS)


def rand_ts_after(t: int) -> int:
    ceiling = min(t + DAY_MS, _TS_MAX_MS)
    return random.randint(t, max(t, ceiling))


def _ms_to_iso(ms: int) -> str:
    dt = datetime.datetime.fromtimestamp(ms / 1000, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _rand_date() -> str:
    return f"{random.randint(1950, 2006)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"


def _rand_uuid() -> str:
    return str(uuid.UUID(int=random.getrandbits(128)))


# ---------------------------------------------------------------------------
# Correlated entities
#
# The gold views join events across topics: PatientCreation to PreEnrollIdentification on
# (tenant, workflow), PatientDeletion to PatientCreation on (tenant, patient), a face
# Deletion to its Enrollment on (tenant, user, authenticator, catalog), ReEnrollment on
# (tenant, workflow). Rows drawn independently almost never meet, so every such row is
# derived from an entity index k in [0, _entity_pool): the same k gives the same tenant,
# patient, workflow, user, authenticator and a base timestamp, in any table.
# ---------------------------------------------------------------------------

_entity_pool = 100_000
_EMPTY_WORKFLOW_RATE = 0.03   # Bronze defaults workflowId to ''; the views dedup these separately


def set_entity_pool(n: int) -> None:
    """Size of the shared entity space. Smaller means more cross-event matches per row."""
    global _entity_pool
    _entity_pool = max(1, min(int(n), len(_PATIENTS)))


def _pick_entity() -> int:
    return random.randrange(_entity_pool)


def _tenant_of(k: int) -> str:
    return _TENANTS[k % len(_TENANTS)]


def _patient_of(k: int) -> str:
    return _PATIENTS[k % len(_PATIENTS)]          # len(_PATIENTS) is a multiple of len(_TENANTS)


def _workflow_of(k: int) -> str:
    return _derived_uuid(_NS_WORKFLOW, k)


def _user_of(k: int) -> str:
    return _USERS[k % len(_USERS)]


def _authenticator_of(k: int) -> str:
    return _derived_uuid(_NS_AUTHENTICATOR, k)


def _catalog_of(k: int, j: int) -> str:
    return _derived_uuid(_NS_CATALOG, k * 2 + j)


def _base_ts(k: int) -> int:
    """A point in the range that depends only on k, leaving a week of headroom at the end
    so events placed after it still fall inside the range."""
    span = _TS_MAX_MS - _TS_MIN_MS - 7 * DAY_MS
    return _TS_MIN_MS + (k * _TS_SPREAD) % span


def _near(k: int, max_offset_ms: int = 3_600_000) -> int:
    """A time shortly after the entity's base time (one workflow's events, one patient's visits)."""
    return min(_base_ts(k) + random.randint(0, max_offset_ms), _TS_MAX_MS)


def _deletion_ts(k: int) -> int:
    """A deletion time for entity k: 10% fall 1 to 30 days before its base time (a deletion
    that precedes its enrollment, which 00050 keeps, as Snowflake V1.155 did); the rest fall
    1 to 400 days after."""
    if random.random() < 0.10:
        t = _base_ts(k) - random.randint(1, 30) * DAY_MS
    else:
        t = _base_ts(k) + random.randint(1, 400) * DAY_MS
    return max(_TS_MIN_MS, min(t, _TS_MAX_MS))


def _maybe_empty_workflow(workflow_id: str) -> str:
    return "" if random.random() < _EMPTY_WORKFLOW_RATE else workflow_id


def _location_of(tenant_id: str) -> str:
    i = _TENANT_IDX[tenant_id] * _LOCATIONS_PER_TENANT
    return _LOCATIONS[i + random.randrange(_LOCATIONS_PER_TENANT)]


# ---------------------------------------------------------------------------
# SQL formatters
# ---------------------------------------------------------------------------

# Python value -> SQL literal. ch_str always quotes. The sql_* functions turn None into NULL.

def ch_str(s: str) -> str:
    """Quote a string for ClickHouse, doubling any single quotes."""
    return "'" + s.replace("'", "''") + "'"


def sql_str(v):
    """str(v) quoted, or NULL for None."""
    return "NULL" if v is None else ch_str(str(v))


def sql_int(v):
    """v as an integer, or NULL for None."""
    return "NULL" if v is None else str(int(v))


def sql_float(v):
    """v with 4 decimal places, or NULL for None."""
    return "NULL" if v is None else f"{v:.4f}"


def sql_bool(v):
    """1 or 0, or NULL for None."""
    return "NULL" if v is None else ("1" if v else "0")


def _arr_s(vals):
    """Array(String)."""
    return "[" + ", ".join(ch_str(v) for v in vals) + "]"


def _arr_id_tuples(pairs):
    """Array(Tuple(tag String, value String)) from (tag, value) pairs."""
    if not pairs:
        return "[]"
    return "[" + ", ".join(f"({ch_str(t)}, {ch_str(v)})" for t, v in pairs) + "]"


def _arr_act_matches(matches):
    """Array(Tuple(patientId String, identifiers Array(Tuple(tag String, value String)), matchingScore Float32))"""
    if not matches:
        return "[]"
    items = []
    for pid, ids, score in matches:
        items.append(f"({ch_str(pid)}, {_arr_id_tuples(ids)}, {sql_float(score)})")
    return "[" + ", ".join(items) + "]"


def _arr_bio_matches(matches):
    """Array(Tuple(userId String, authenticatorId String, catalogId String, matchingScore Float32))"""
    if not matches:
        return "[]"
    return "[" + ", ".join(f"({ch_str(u)}, {ch_str(a)}, {ch_str(c)}, {sql_float(s)})" for u, a, c, s in matches) + "]"


def _map_ss(d):
    """Map(String, String)."""
    if not d:
        return "{}"
    items = ", ".join(f"{ch_str(k)}: {ch_str(v)}" for k, v in d.items())
    return "{" + items + "}"


# ---------------------------------------------------------------------------
# Shared metadata
# ---------------------------------------------------------------------------

_METADATA_COLS = (
    "metadata_version", "metadata_eventId", "metadata_tenantId",
    "metadata_actorUserId", "metadata_eventName", "metadata_actionType",
    "metadata_occurredAt", "metadata_workflowId", "metadata_serviceName",
)


def _metadata_vals(tenant_id, event_name, action_type, service, occurred_at, workflow_id=None):
    """workflow_id None draws a fresh random workflow; pass '' or a shared id to control it."""
    return [
        ch_str("1"),
        ch_str(_rand_uuid()),
        ch_str(tenant_id),
        ch_str(random.choice(_USERS)),
        ch_str(event_name),
        ch_str(action_type),
        str(occurred_at),
        ch_str(_rand_uuid() if workflow_id is None else workflow_id),
        ch_str(service),
    ]


def _match_score():
    """Confidence of a face or identifier match: 0.6 to 1.0."""
    return round(random.uniform(0.6, 1.0), 4)


def _rand_identifiers(n=None):
    n = n if n is not None else random.randint(1, 3)
    tags = random.sample(_IDENTIFIER_TAGS, min(n, len(_IDENTIFIER_TAGS)))
    return [(tag, _rand_uuid()[:8]) for tag in tags]


# ---------------------------------------------------------------------------
# face_biometric_events helpers (deeply nested, repeated sub-blocks)
# ---------------------------------------------------------------------------

_DEVICE_INFO_SUFFIXES   = ("deviceId", "deviceName", "frameRate", "height", "width")
_ANALYSIS_RESULT_SUFFIXES = (
    "quality", "qualityThreshold", "metadata",
    "livenessProbability", "livenessThreshold",
    "realnessProbability", "realnessThreshold",
)
_LIVENESS_VALIDNESS_SUFFIXES = (
    "brightness", "brightPixelPct", "darkPixelPct", "faceWidth", "faceHeight",
    "sharpness", "frontality", "livenessIsValid", "livenessFeedback",
    "acceptability", "maskProbability", "faceRollAngle",
)


def _analysis_result_cols(prefix):
    """24 columns: 7 basic + 5 deviceInfo + 12 livenessValidness."""
    cols = [f"{prefix}_{s}" for s in _ANALYSIS_RESULT_SUFFIXES]
    cols += [f"{prefix}_deviceInfo_{s}" for s in _DEVICE_INFO_SUFFIXES]
    cols += [f"{prefix}_livenessValidness_{s}" for s in _LIVENESS_VALIDNESS_SUFFIXES]
    return tuple(cols)


def _analysis_result_vals():
    """Values for the 24 columns of _analysis_result_cols(), in the same order."""
    # betavariate(4, 1.5) skews toward 1.0, matching production where most
    # captured frames have high quality; scaled to [0.5, 1.0] floor.
    quality       = round(0.5 + 0.5 * random.betavariate(4, 1.5), 4)
    threshold     = round(random.uniform(0.4, 0.8), 4)
    # betavariate(8, 2) skews strongly toward 1.0: enrolled users almost
    # always pass liveness and realness checks.
    liveness_prob = round(random.betavariate(8, 2), 4)
    liveness_thr  = round(random.uniform(0.5, 0.9), 4)
    realness_prob = round(random.betavariate(8, 2), 4)
    realness_thr  = round(random.uniform(0.5, 0.9), 4)
    vals = [
        sql_float(quality), sql_float(threshold), _map_ss({}),
        sql_float(liveness_prob), sql_float(liveness_thr),
        sql_float(realness_prob), sql_float(realness_thr),
    ]
    # deviceInfo
    vals += [
        ch_str(_rand_uuid()[:16]),
        ch_str(random.choice(_DEVICE_NAMES)),
        str(random.choice([15, 24, 30])),
        str(random.randint(480, 1080)),
        str(random.randint(640, 1920)),
    ]
    # livenessValidness
    vals += [
        sql_float(round(random.uniform(0.0, 1.0), 4)),   # brightness
        sql_float(round(random.uniform(0.0, 0.3), 4)),   # brightPixelPct
        sql_float(round(random.uniform(0.0, 0.3), 4)),   # darkPixelPct
        sql_float(round(random.uniform(100, 400), 2)),    # faceWidth
        sql_float(round(random.uniform(100, 400), 2)),    # faceHeight
        sql_float(round(random.betavariate(4, 1.5), 4)), # sharpness — skewed high
        sql_float(round(random.uniform(-10, 10), 4)),     # frontality (rotation angle)
        sql_bool(random.random() > 0.1),
        _arr_s([]),
        sql_float(round(random.betavariate(5, 1.5), 4)), # acceptability — skewed high
        sql_float(round(random.uniform(0.0, 0.1), 4)),   # maskProbability — usually low
        sql_float(round(random.uniform(-5.0, 5.0), 4)),  # faceRollAngle
    ]
    return vals


# ---------------------------------------------------------------------------
# Event type weights
# Source: derived from production Kafka topic event-count telemetry sampled
# over a 30-day period. Update by re-running the event-count query against
# the Kafka lag dashboard and replacing the values below.
# ---------------------------------------------------------------------------

_PAT_AUDIT_TYPES   = ["PatientCreation", "PatientSearch", "PatientRead", "PatientDeletion", "ConsentSaved", "PatientUpdate"]
_PAT_AUDIT_WEIGHTS = [18.0, 13.1, 36.7, 26.0, 0.5, 5.8]

_ACTIVITY_TYPES   = ["PreEnrollIdentification", "Verification", "Identification", "DemographicIdentification", "PreDemographicsUpdateVerification", "EmergencySearch", "WorkflowStarted"]
_ACTIVITY_WEIGHTS = [54.0, 11.0, 15.0, 2.3, 0.04, 0.8, 16.9]

_FACE_BIO_TYPES   = ["Enrollment", "Identification", "Verification", "Deletion", "AnalysisResult"]
_FACE_BIO_WEIGHTS = [18.2, 11.7, 7.8, 19.0, 43.2]

_PHOTO_TYPES   = ["PhotoAdded", "PhotoUpdated"]
_PHOTO_WEIGHTS = [95.0, 5.0]

# Pre-computed cumulative weights — passed as cum_weights= to random.choices()
# so Python skips the O(n) accumulate step on every call.
_PAT_AUDIT_CUM_WEIGHTS = list(itertools.accumulate(_PAT_AUDIT_WEIGHTS))
_ACTIVITY_CUM_WEIGHTS  = list(itertools.accumulate(_ACTIVITY_WEIGHTS))
_FACE_BIO_CUM_WEIGHTS  = list(itertools.accumulate(_FACE_BIO_WEIGHTS))
_PHOTO_CUM_WEIGHTS     = list(itertools.accumulate(_PHOTO_WEIGHTS))


# ---------------------------------------------------------------------------
# patient_audit_events
# ---------------------------------------------------------------------------

_PAT_AUDIT_CREATED_COLS = _METADATA_COLS + (
    "patientCreated_patientId", "patientCreated_race", "patientCreated_dateOfBirth",
    "patientCreated_sex", "patientCreated_createdBy", "patientCreated_createdAt",
    "patientCreated_createdTimestamp", "patientCreated_identifiers",
    "patientCreated_consentId", "patientCreated_assuranceLevel",
    "patientCreated_source", "patientCreated_locationId",
)

_PAT_AUDIT_SEARCHED_COLS = _METADATA_COLS + (
    "patientSearched_patientIds", "patientSearched_searchedBy",
    "patientSearched_searchedAt", "patientSearched_createdTimestamp",
    "patientSearched_locationId",
)

_PAT_AUDIT_READ_COLS = _METADATA_COLS + (
    "patientRead_patientId", "patientRead_readBy", "patientRead_readAt",
    "patientRead_createdTimestamp", "patientRead_identifiers", "patientRead_locationId",
)

_PAT_AUDIT_DELETED_COLS = _METADATA_COLS + (
    "patientDeleted_patientId", "patientDeleted_deletedBy", "patientDeleted_deletedAt",
    "patientDeleted_createdTimestamp", "patientDeleted_identifiers", "patientDeleted_locationId",
)

_PAT_AUDIT_CONSENT_COLS = _METADATA_COLS + (
    "consentSaved_consentId", "consentSaved_firstName", "consentSaved_lastName",
    "consentSaved_email", "consentSaved_required", "consentSaved_granted",
    "consentSaved_version", "consentSaved_createdBy", "consentSaved_createdAt",
    "consentSaved_createdTimestamp", "consentSaved_locationId",
)

_PAT_AUDIT_UPDATED_COLS = _METADATA_COLS + (
    "patientUpdated_patientId", "patientUpdated_updatedDemographicType",
    "patientUpdated_oldValue", "patientUpdated_newValue", "patientUpdated_isEncrypted",
    "patientUpdated_identifiers", "patientUpdated_updatedTimestamp",
    "patientUpdated_updatedBy", "patientUpdated_locationId",
)

_PAT_AUDIT_COL_MAP = {
    "PatientCreation": _PAT_AUDIT_CREATED_COLS,
    "PatientSearch":   _PAT_AUDIT_SEARCHED_COLS,
    "PatientRead":     _PAT_AUDIT_READ_COLS,
    "PatientDeletion": _PAT_AUDIT_DELETED_COLS,
    "ConsentSaved":    _PAT_AUDIT_CONSENT_COLS,
    "PatientUpdate":   _PAT_AUDIT_UPDATED_COLS,
}


_PAT_AUDIT_SERVICE = "patient-audit-service"


def _audit_metadata(event_type, tenant, ts, workflow_id=None):
    return _metadata_vals(tenant, event_type, event_type, _PAT_AUDIT_SERVICE, ts, workflow_id)


# One builder per event type. Each takes the entity index k and returns the event's values in
# the order of its _PAT_AUDIT_*_COLS tuple.

def _patient_creation_vals(k):
    tenant = _tenant_of(k)
    # Shares (tenant, workflow) with the PreEnrollIdentification of the same k.
    ts = _near(k)
    metadata = _audit_metadata("PatientCreation", tenant, ts, _maybe_empty_workflow(_workflow_of(k)))
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(random.choice(["White", "Black", "Asian", "Other", None])),
        sql_str(_rand_date()),
        sql_str(random.choice(_SEXES)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_rand_uuid()),
        sql_str(random.choice(_ASSURANCE_LEVELS)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
    ]


def _patient_search_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _audit_metadata("PatientSearch", tenant, ts)
    searched_ids = [random.choice(_PATIENTS) for _ in range(random.randint(0, 5))]
    return metadata + [
        _arr_s(searched_ids),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_location_of(tenant)),
    ]


def _patient_read_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _audit_metadata("PatientRead", tenant, ts)
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_location_of(tenant)),
    ]


def _patient_deletion_vals(k):
    tenant = _tenant_of(k)
    # Same (tenant, patient) as the creation of k, so audit_extract can restore the
    # original enrollment source; usually after it, occasionally before.
    ts = _deletion_ts(k)
    metadata = _audit_metadata("PatientDeletion", tenant, ts)
    deleted_by = "Data retention policy" if random.random() < 0.10 else random.choice(_USERS)
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(deleted_by),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_location_of(tenant)),
    ]


def _consent_saved_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k)
    metadata = _audit_metadata("ConsentSaved", tenant, ts)
    return metadata + [
        sql_str(_rand_uuid()),
        sql_str(random.choice(_FIRST_NAMES)),
        sql_str(random.choice(_LAST_NAMES)),
        sql_str(f"{random.choice(_FIRST_NAMES).lower()}@example.com"),
        sql_bool(True),
        sql_bool(random.random() > 0.1),
        sql_str(f"v{random.randint(1, 5)}.{random.randint(0, 9)}"),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_location_of(tenant)),
    ]


def _patient_update_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    demographic_type = random.choices(_UPDATE_DEMOGRAPHIC_TYPES, weights=_UPDATE_DEMOGRAPHIC_WEIGHTS, k=1)[0]
    # A ReEnrollment update shares (tenant, workflow) with the face Enrollment of k (arm 7).
    # Any other update gets a fresh random workflow.
    workflow_id = _workflow_of(k) if demographic_type == "ReEnrollment" else None
    metadata = _audit_metadata("PatientUpdate", tenant, ts, workflow_id)
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(demographic_type),
        sql_str(_rand_uuid()[:12]),   # oldValue
        sql_str(_rand_uuid()[:12]),   # newValue
        sql_bool(random.random() > 0.5),
        _arr_id_tuples(_rand_identifiers()),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_USERS)),
        sql_str(_location_of(tenant)),
    ]


_PAT_AUDIT_BUILDERS = {
    "PatientCreation": _patient_creation_vals,
    "PatientSearch":   _patient_search_vals,
    "PatientRead":     _patient_read_vals,
    "PatientDeletion": _patient_deletion_vals,
    "ConsentSaved":    _consent_saved_vals,
    "PatientUpdate":   _patient_update_vals,
}


def _gen_patient_audit_row():
    event_type = random.choices(_PAT_AUDIT_TYPES, cum_weights=_PAT_AUDIT_CUM_WEIGHTS, k=1)[0]
    k = _pick_entity()
    vals = _PAT_AUDIT_BUILDERS[event_type](k)
    return event_type, _PAT_AUDIT_COL_MAP[event_type], "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# activity_events
# ---------------------------------------------------------------------------

_ACT_PRE_ENROLL_COLS = _METADATA_COLS + (
    "preEnrollIdentification_dateOfBirth",
    "preEnrollIdentification_createdBy",
    "preEnrollIdentification_createdAt",
    "preEnrollIdentification_createdTimestamp",
    "preEnrollIdentification_source",
    "preEnrollIdentification_locationId",
    "preEnrollIdentification_identifier_tag",
    "preEnrollIdentification_identifier_value",
    "preEnrollIdentification_match_patientId",
    "preEnrollIdentification_match_identifiers",
    "preEnrollIdentification_match_matchingScore",
)

_ACT_IDENTIFICATION_COLS = _METADATA_COLS + (
    "identification_matches",
    "identification_createdBy",
    "identification_createdAt",
    "identification_dateOfBirth",
    "identification_createdTimestamp",
    "identification_source",
    "identification_locationId",
)

_ACT_VERIFICATION_COLS = _METADATA_COLS + (
    "verification_patientId",
    "verification_createdBy",
    "verification_createdAt",
    "verification_createdTimestamp",
    "verification_source",
    "verification_locationId",
    "verification_identifier_tag",
    "verification_identifier_value",
    "verification_match_patientId",
    "verification_match_identifiers",
    "verification_match_matchingScore",
)

_ACT_DEMO_ID_COLS = _METADATA_COLS + (
    "demographicIdentification_demographicTypes",
    "demographicIdentification_createdBy",
    "demographicIdentification_createdAt",
    "demographicIdentification_createdTimestamp",
    "demographicIdentification_source",
    "demographicIdentification_locationId",
    "demographicIdentification_match_patientId",
    "demographicIdentification_match_identifiers",
    "demographicIdentification_match_matchingScore",
)

_ACT_PRE_DEMO_VERIFY_COLS = _METADATA_COLS + (
    "preDemographicsUpdateVerification_patientId",
    "preDemographicsUpdateVerification_createdBy",
    "preDemographicsUpdateVerification_createdAt",
    "preDemographicsUpdateVerification_createdTimestamp",
    "preDemographicsUpdateVerification_source",
    "preDemographicsUpdateVerification_identifier_tag",
    "preDemographicsUpdateVerification_identifier_value",
    "preDemographicsUpdateVerification_match_patientId",
    "preDemographicsUpdateVerification_match_identifiers",
    "preDemographicsUpdateVerification_match_matchingScore",
)

_ACT_EMERGENCY_COLS = _METADATA_COLS + (
    "emergencySearch_matches",
    "emergencySearch_createdBy",
    "emergencySearch_createdAt",
    "emergencySearch_createdTimestamp",
    "emergencySearch_source",
    "emergencySearch_locationId",
)

_ACT_WORKFLOW_COLS = _METADATA_COLS + (
    "workflowStarted_workflow",
    "workflowStarted_createdBy",
    "workflowStarted_createdAt",
    "workflowStarted_createdTimestamp",
)

_ACT_COL_MAP = {
    "PreEnrollIdentification":          _ACT_PRE_ENROLL_COLS,
    "Verification":                     _ACT_VERIFICATION_COLS,
    "Identification":                   _ACT_IDENTIFICATION_COLS,
    "DemographicIdentification":        _ACT_DEMO_ID_COLS,
    "PreDemographicsUpdateVerification": _ACT_PRE_DEMO_VERIFY_COLS,
    "EmergencySearch":                  _ACT_EMERGENCY_COLS,
    "WorkflowStarted":                  _ACT_WORKFLOW_COLS,
}


_ACTIVITY_SERVICE = "activity-service"


def _activity_metadata(event_type, tenant, ts, workflow_id=None):
    return _metadata_vals(tenant, event_type, event_type, _ACTIVITY_SERVICE, ts, workflow_id)


def _random_or_empty_workflow():
    """A fresh workflow id, or '' for the few events the source leaves without one."""
    return _maybe_empty_workflow(_rand_uuid())


def _match_vals(matched, patient_id=None):
    """The three match_* values: patient id, identifiers and score. An unmatched event gets
    '', no identifiers and a score of 0. A matched one gets patient_id, or a random patient
    when none is given."""
    if not matched:
        return [sql_str(""), _arr_id_tuples([]), sql_float(0.0)]
    if patient_id is None:
        patient_id = random.choice(_PATIENTS)
    return [sql_str(patient_id), _arr_id_tuples(_rand_identifiers(1)), sql_float(_match_score())]


def _rand_identifier_pair():
    return random.choice(_IDENTIFIER_TAGS), _rand_uuid()[:8]


def _act_matches(k, n_max=3):
    """Matches for entity k: the patient of k first (so identification activity attaches to a
    patient of this tenant), then random others."""
    n = random.randint(0, n_max)
    out = []
    for i in range(n):
        pid = _patient_of(k) if i == 0 else random.choice(_PATIENTS)
        out.append((pid, _rand_identifiers(1), _match_score()))
    return out


# One builder per event type. Each takes the entity index k and returns the event's values in
# the order of its _ACT_*_COLS tuple.

def _pre_enroll_identification_vals(k):
    tenant = _tenant_of(k)
    # Shares (tenant, workflow) with the PatientCreation of k. About a quarter find a
    # match (SuccessWithDuplicateFound / DuplicateFound); the rest have none ('').
    ts = _near(k)
    metadata = _activity_metadata("PreEnrollIdentification", tenant, ts,
                                  _maybe_empty_workflow(_workflow_of(k)))
    id_tag, id_value = _rand_identifier_pair()
    has_match = random.random() < 0.25
    return metadata + [
        sql_str(_rand_date()),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(has_match)


def _identification_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("Identification", tenant, ts, _random_or_empty_workflow())
    matches = _act_matches(k)
    return metadata + [
        _arr_act_matches(matches),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_str(_rand_date()),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
    ]


def _verification_vals(k):
    tenant = _tenant_of(k)
    patient = _patient_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("Verification", tenant, ts, _random_or_empty_workflow())
    id_tag, id_value = _rand_identifier_pair()
    matched = random.random() < 0.85
    return metadata + [
        sql_str(patient),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(matched, patient)


def _demographic_identification_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("DemographicIdentification", tenant, ts, _random_or_empty_workflow())
    demographic_types = random.sample(_DEMOGRAPHIC_TYPES, random.randint(1, 3))
    matched = random.random() < 0.8
    return metadata + [
        _arr_s(demographic_types),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
    ] + _match_vals(matched, _patient_of(k))


def _pre_demographics_update_verification_vals(k):
    tenant = _tenant_of(k)
    patient = _patient_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("PreDemographicsUpdateVerification", tenant, ts)
    id_tag, id_value = _rand_identifier_pair()
    return metadata + [
        sql_str(patient),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(True, patient)


def _emergency_search_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("EmergencySearch", tenant, ts, _random_or_empty_workflow())
    matches = _act_matches(k)
    return metadata + [
        _arr_act_matches(matches),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_PATIENT_SOURCES)),
        sql_str(_location_of(tenant)),
    ]


def _workflow_started_vals(k):
    ts = _near(k)
    metadata = _activity_metadata("WorkflowStarted", _tenant_of(k), ts)
    return metadata + [
        sql_str(random.choice(_WORKFLOWS)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
    ]


_ACT_BUILDERS = {
    "PreEnrollIdentification":           _pre_enroll_identification_vals,
    "Verification":                      _verification_vals,
    "Identification":                    _identification_vals,
    "DemographicIdentification":         _demographic_identification_vals,
    "PreDemographicsUpdateVerification": _pre_demographics_update_verification_vals,
    "EmergencySearch":                   _emergency_search_vals,
    "WorkflowStarted":                   _workflow_started_vals,
}


def _gen_activity_row():
    event_type = random.choices(_ACTIVITY_TYPES, cum_weights=_ACTIVITY_CUM_WEIGHTS, k=1)[0]
    k = _pick_entity()
    vals = _ACT_BUILDERS[event_type](k)
    return event_type, _ACT_COL_MAP[event_type], "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# data_import_events
# ---------------------------------------------------------------------------

_DATA_IMPORT_COLS = _METADATA_COLS + (
    "dataImportProcessingResult_fhirResourceId",
    "dataImportProcessingResult_patientId",
    "dataImportProcessingResult_identifiers",
    "dataImportProcessingResult_result",
    "dataImportProcessingResult_detail",
    "dataImportProcessingResult_import_job_id",
    "dataImportProcessingResult_createdTimestamp",
)


def _gen_data_import_row():
    k = _pick_entity()
    ts = _near(k, MONTH_MS)
    metadata = _metadata_vals(_tenant_of(k), "DataImportProcessingResult", "DataImportProcessingResult",
                              "data-import-service", ts)
    result = random.choice(_IMPORT_RESULTS)
    detail = "Duplicate patient record detected" if result == "DUPLICATE" else ""
    vals = metadata + [
        sql_str(_rand_uuid()),                                      # fhirResourceId
        sql_str(_patient_of(k)),
        _arr_id_tuples(_rand_identifiers(random.randint(1, 4))),
        sql_str(result),
        sql_str(detail),
        sql_str(_rand_uuid()),                                      # import_job_id
        sql_int(rand_ts_after(ts)),
    ]
    return "DataImportProcessingResult", _DATA_IMPORT_COLS, "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# face_biometric_events
# ---------------------------------------------------------------------------

_FB_ENROLLMENT_COLS = _METADATA_COLS + (
    "enrollment_userId", "enrollment_authenticatorId", "enrollment_catalogId",
    "enrollment_createdBy", "enrollment_createdAt", "enrollment_createdTimestamp",
    "enrollment_photoId", "enrollment_source",
    "enrollment_deviceInfo_deviceId", "enrollment_deviceInfo_deviceName",
    "enrollment_deviceInfo_frameRate", "enrollment_deviceInfo_height", "enrollment_deviceInfo_width",
) + _analysis_result_cols("enrollment_analysisResult")

_FB_IDENTIFICATION_COLS = _METADATA_COLS + (
    "identification_matches",
    "identification_createdBy", "identification_createdAt", "identification_createdTimestamp",
    "identification_deviceInfo_deviceId", "identification_deviceInfo_deviceName",
    "identification_deviceInfo_frameRate", "identification_deviceInfo_height", "identification_deviceInfo_width",
) + _analysis_result_cols("identification_analysisResult")

_FB_VERIFICATION_COLS = _METADATA_COLS + (
    "verification_userId", "verification_createdBy", "verification_createdAt",
    "verification_createdTimestamp",
    "verification_match_userId", "verification_match_authenticatorId",
    "verification_match_catalogId", "verification_match_matchingScore",
    "verification_deviceInfo_deviceId", "verification_deviceInfo_deviceName",
    "verification_deviceInfo_frameRate", "verification_deviceInfo_height", "verification_deviceInfo_width",
) + _analysis_result_cols("verification_analysisResult")

_FB_DELETION_COLS = _METADATA_COLS + (
    "deletion_userId", "deletion_authenticatorId", "deletion_catalogId",
    "deletion_createdBy", "deletion_createdAt", "deletion_createdTimestamp",
)

_FB_ANALYSIS_COLS = _METADATA_COLS + (
    "analysisResult_quality", "analysisResult_qualityThreshold", "analysisResult_metadata",
    "analysisResult_livenessProbability", "analysisResult_livenessThreshold",
    "analysisResult_realnessProbability", "analysisResult_realnessThreshold",
    "analysisResult_deviceInfo_deviceId", "analysisResult_deviceInfo_deviceName",
    "analysisResult_deviceInfo_frameRate", "analysisResult_deviceInfo_height", "analysisResult_deviceInfo_width",
    "analysisResult_livenessValidness_brightness", "analysisResult_livenessValidness_brightPixelPct",
    "analysisResult_livenessValidness_darkPixelPct", "analysisResult_livenessValidness_faceWidth",
    "analysisResult_livenessValidness_faceHeight", "analysisResult_livenessValidness_sharpness",
    "analysisResult_livenessValidness_frontality", "analysisResult_livenessValidness_livenessIsValid",
    "analysisResult_livenessValidness_livenessFeedback", "analysisResult_livenessValidness_acceptability",
    "analysisResult_livenessValidness_maskProbability", "analysisResult_livenessValidness_faceRollAngle",
)

_FB_COL_MAP = {
    "Enrollment":     _FB_ENROLLMENT_COLS,
    "Identification": _FB_IDENTIFICATION_COLS,
    "Verification":   _FB_VERIFICATION_COLS,
    "Deletion":       _FB_DELETION_COLS,
    "AnalysisResult": _FB_ANALYSIS_COLS,
}


def _device_vals():
    return [
        sql_str(_rand_uuid()[:16]),
        sql_str(random.choice(_DEVICE_NAMES)),
        str(random.choice([15, 24, 30])),
        str(random.randint(480, 1080)),
        str(random.randint(640, 1920)),
    ]


def _capture_vals():
    """The deviceInfo and analysisResult columns that follow the event-specific ones."""
    return _device_vals() + _analysis_result_vals()


_FACE_BIO_SERVICE = "face-biometric-service"


def _face_bio_metadata(event_type, tenant, ts, workflow_id=None):
    return _metadata_vals(tenant, event_type, event_type, _FACE_BIO_SERVICE, ts, workflow_id)


# One builder per event type. Each takes the entity index k and returns the event's values in
# the order of its _FB_*_COLS tuple.

def _enrollment_vals(k):
    # (tenant, user, authenticator, catalog) is what 00050 matches deletions on; the
    # workflow is shared with a ReEnrollment PatientUpdate of the same k (arm 7).
    ts = _near(k)
    metadata = _face_bio_metadata("Enrollment", _tenant_of(k), ts, _maybe_empty_workflow(_workflow_of(k)))
    return metadata + [
        sql_str(_user_of(k)),
        sql_str(_authenticator_of(k)),
        sql_str(_catalog_of(k, random.randint(0, 1))),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_rand_uuid()),
        # ActiveTenants (00045) needs source = 'patient'; a minority use another source
        # so the Registrar mapping of ReEnrollment (arm 7) is exercised too.
        sql_str("patient" if random.random() < 0.85 else "registrar"),
    ] + _capture_vals()


def _face_identification_vals(k):
    ts = _near(k, MONTH_MS)
    metadata = _face_bio_metadata("Identification", _tenant_of(k), ts)
    matches = [(_rand_uuid(), _rand_uuid(), _rand_uuid(), _match_score())
               for _ in range(random.randint(0, 3))]
    return metadata + [
        _arr_bio_matches(matches),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
    ] + _capture_vals()


def _face_verification_vals(k):
    ts = _near(k, MONTH_MS)
    metadata = _face_bio_metadata("Verification", _tenant_of(k), ts)
    return metadata + [
        sql_str(_user_of(k)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_user_of(k)),
        sql_str(_authenticator_of(k)),
        sql_str(_catalog_of(k, random.randint(0, 1))),
        sql_float(_match_score()),
    ] + _capture_vals()


def _face_deletion_vals(k):
    # Same identifiers as an Enrollment of k. A deletion removes one catalog, so a user
    # enrolled in two catalogs is only fully deleted once both are deleted (00050).
    ts = _deletion_ts(k)
    metadata = _face_bio_metadata("Deletion", _tenant_of(k), ts)
    return metadata + [
        sql_str(_user_of(k)),
        sql_str(_authenticator_of(k)),
        sql_str(_catalog_of(k, random.randint(0, 1))),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
    ]


def _analysis_result_event_vals(k):
    ts = _near(k, MONTH_MS)
    metadata = _face_bio_metadata("AnalysisResult", _tenant_of(k), ts)
    return metadata + _analysis_result_vals()


_FB_BUILDERS = {
    "Enrollment":     _enrollment_vals,
    "Identification": _face_identification_vals,
    "Verification":   _face_verification_vals,
    "Deletion":       _face_deletion_vals,
    "AnalysisResult": _analysis_result_event_vals,
}


def _gen_face_biometric_row():
    event_type = random.choices(_FACE_BIO_TYPES, cum_weights=_FACE_BIO_CUM_WEIGHTS, k=1)[0]
    k = _pick_entity()
    vals = _FB_BUILDERS[event_type](k)
    return event_type, _FB_COL_MAP[event_type], "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# configuration_audit_events
# ---------------------------------------------------------------------------

_CONFIG_AUDIT_COLS = _METADATA_COLS + (
    "configurationSnapshot_name",
    "configurationSnapshot_value",
    "configurationSnapshot_action",
    "configurationSnapshot_triggeredTimestamp",
    "configurationSnapshot_triggredBy",   # intentional typo — matches DDL
)


def _config_value(name):
    """A plausible JSON or numeric value for the configuration named `name`."""
    if name == _SETTINGS_NAME:
        # Snapshots change over time (the view takes the latest per tenant); one in ten
        # carries no retention value, which leaves the tenant on the 36-month default.
        if random.random() < 0.10:
            return '{"Settings": {}}'
        months = random.choice(_RETENTION_MONTHS)
        return f'{{"Settings": {{"minimumDataRetentionPeriod": {{"Value": {months}}}}}}}'
    if "threshold" in name or "minimum" in name:
        return str(round(random.uniform(0.5, 0.99), 4))
    return str(random.randint(1, 100))


def _gen_config_audit_row():
    tenant = random.choice(_TENANTS)
    ts = rand_ts()
    metadata = _metadata_vals(tenant, "ConfigurationSnapshot", "ConfigurationSnapshot",
                              "configuration-audit-service", ts)
    action = random.choice(_CONFIG_ACTIONS)
    name = random.choice(_CONFIG_NAMES)
    value = _config_value(name)
    vals = metadata + [
        sql_str(name),
        sql_str(value),
        sql_str(action),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_USERS)),
    ]
    return "ConfigurationSnapshot", _CONFIG_AUDIT_COLS, "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# photo_events
# ---------------------------------------------------------------------------

_PHOTO_ADDED_COLS = _METADATA_COLS + (
    "photoAdded_patientId", "photoAdded_photoId",
    "photoAdded_createdBy", "photoAdded_createdAt", "photoAdded_createdTimestamp",
)

_PHOTO_UPDATED_COLS = _METADATA_COLS + (
    "photoUpdated_patientId", "photoUpdated_createdBy",
    "photoUpdated_createdAt", "photoUpdated_createdTimestamp",
    "photoUpdated_identifiers",
)

_PHOTO_COL_MAP = {
    "PhotoAdded":   _PHOTO_ADDED_COLS,
    "PhotoUpdated": _PHOTO_UPDATED_COLS,
}


def _photo_added_vals(metadata, k, ts):
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(_rand_uuid()),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
    ]


def _photo_updated_vals(metadata, k, ts):
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers(random.randint(0, 2))),
    ]


_PHOTO_BUILDERS = {
    "PhotoAdded":   _photo_added_vals,
    "PhotoUpdated": _photo_updated_vals,
}


def _gen_photo_row():
    event_type = random.choices(_PHOTO_TYPES, cum_weights=_PHOTO_CUM_WEIGHTS, k=1)[0]
    k = _pick_entity()
    ts = _near(k, MONTH_MS)
    metadata = _metadata_vals(_tenant_of(k), event_type, event_type, "photo-service", ts)
    vals = _PHOTO_BUILDERS[event_type](metadata, k, ts)
    return event_type, _PHOTO_COL_MAP[event_type], "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# hl7_outbound_events
# ---------------------------------------------------------------------------

_HL7_COLS = _METADATA_COLS + (
    "photo_upload_outbound_event_id",
    "photo_upload_offset",
    "photo_upload_created_timestamp",
    "photo_upload_updated_timestamp",
    "photo_upload_errored",
    "photo_upload_hl7_sent_timestamp",
    "photo_upload_created_by",
    "photo_upload_patient_id",
    "photo_upload_processed",
)


def _gen_hl7_row():
    k = _pick_entity()
    ts = _near(k, MONTH_MS)
    metadata = _metadata_vals(_tenant_of(k), "PhotoUpload", "PhotoUpload", "hl7-outbound-service", ts)
    updated_ts = rand_ts_after(ts)
    errored = random.random() < 0.05
    processed = (not errored) and random.random() > 0.02
    # hl7_outbound_summary (00049) counts a row as unsent when the sent timestamp IS NULL and
    # it is not processed, so an unsent row carries NULL, not 0.
    sent_ts = rand_ts_after(updated_ts) if processed else None
    vals = metadata + [
        sql_str(_rand_uuid()),                           # outbound_event_id
        sql_int(random.randrange(0, 10_000_000, 100)),   # offset
        sql_int(ts),
        sql_int(updated_ts),
        sql_bool(errored),
        sql_int(sent_ts),
        sql_str(random.choice(_USERS)),
        sql_str(_patient_of(k)),
        sql_bool(processed),
    ]
    return "PhotoUpload", _HL7_COLS, "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# locations (reference data written by dl-api, 00035; not a Kafka topic)
# ---------------------------------------------------------------------------

_LOCATION_COLS = (
    "tenant_id", "id", "external_id", "name", "metadata", "is_archived",
    "created_by", "created_at", "modified_by", "modified_at",
)
_LOCATION_NAMES = ["Main Hospital", "North Clinic", "South Clinic", "ED", "Radiology", "Cardiology",
                   "Oncology", "Pediatrics", "Registration", "Outpatient Lab"]
_location_seq = 0


def _reset_location_seq() -> None:
    global _location_seq
    _location_seq = 0


def _gen_location_row():
    """Emits each (tenant, id) once, in order; the event generators draw location_id from the
    same per-tenant slice, so every event location resolves. Fixed at len(_LOCATIONS) rows."""
    global _location_seq
    i = _location_seq % len(_LOCATIONS)
    _location_seq += 1
    tenant = _TENANTS[i // _LOCATIONS_PER_TENANT]
    # One of 1000 consecutive days from 2021-01-01 (to 2023-09), as a DateTime64(9) literal.
    created_iso = _ms_to_iso(_TS_MIN_MS + (i % 1000) * DAY_MS)
    created = created_iso.replace("T", " ").replace("Z", ".000000000")
    archived = i % 17 == 0
    modified = i % 5 == 0
    vals = [
        sql_str(tenant),
        sql_str(_LOCATIONS[i]),
        sql_str(f"ext-{i:05d}") if i % 3 else "NULL",
        sql_str(f"{random.choice(_LOCATION_NAMES)} {i % _LOCATIONS_PER_TENANT + 1}"),
        sql_str(f'{{"timezone": "America/New_York", "floor": {i % 9}}}'),
        sql_bool(archived),
        sql_str("ipa-import"),
        sql_str(created),
        sql_str("ipa-import") if modified else "NULL",
        sql_str(created) if modified else "NULL",
    ]
    return "Location", _LOCATION_COLS, "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# icp_idv.idv_proofing_events_silver_mv (IDV proofing events; not a patient_secure table)
# ---------------------------------------------------------------------------
# idv_entitlement_inquiries (00051) and entitlements_usage (00053) read this table from the
# icp_idv database, where the IDV pipeline owns it. It is generated only when named in --tables,
# and only for a sandbox: a shared cluster's copy is populated by that pipeline.

_IDV_COLS = (
    "event_type", "metadata_tenantId", "metadata_eventName", "metadata_actionType",
    "inquiry_id", "template_type", "env", "completed_at_ts", "occurred_at", "verification_count",
)
# the four template types entitlements_usage counts as patient-secure-idv, then the four it
# counts as eam-idv
_IDV_TEMPLATES = ["patient-account", "patient-enroll", "patient-enroll-ial2", "patient-account-ial1",
                  "sspr", "epcs", "help-desk", "carelink"]
_IDV_TEMPLATE_WEIGHTS = [30.0, 25.0, 5.0, 5.0, 15.0, 10.0, 5.0, 5.0]
_IDV_FINAL_STATES = ["SUCCEEDED", "FAILED", "EXPIRED"]
_IDV_FINAL_WEIGHTS = [80.0, 15.0, 5.0]
_IDV_NOISE_RATE = 0.15      # rows the finished-inquiry predicate must exclude
_IDV_SANDBOX_RATE = 0.10    # env != 'prod', excluded by entitlements_usage
_IDV_NO_COMPLETED_AT_RATE = 0.20   # of the remaining rows; the view falls back to occurred_at


def _ms_to_dt64(ms: int) -> str:
    """A DateTime64(3) literal: 'YYYY-MM-DD HH:MM:SS.mmm' in UTC."""
    dt = datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


def _gen_idv_row():
    k = _pick_entity()
    tenant = _tenant_of(k)
    occurred = _near(k, MONTH_MS)
    template = random.choices(_IDV_TEMPLATES, _IDV_TEMPLATE_WEIGHTS)[0]
    env = "sandbox" if random.random() < _IDV_SANDBOX_RATE else "prod"
    state = random.choices(_IDV_FINAL_STATES, _IDV_FINAL_WEIGHTS)[0]

    # A finished inquiry: the completion event, whose name and action type agree.
    event_type, event_name, action_type = "inquiryCompleted", f"inquiry:{state}", state
    completed_at = occurred
    verification_count = random.randint(1, 3)

    if random.random() < _IDV_NOISE_RATE:
        # Break one clause of the finished-inquiry predicate, so the view has rows to exclude.
        variant = random.choice(["created", "no_verification", "mismatched_state"])
        if variant == "created":
            event_type, event_name, action_type = "inquiryCreated", "inquiry:CREATED", "CREATED"
            completed_at = None
        elif variant == "no_verification":
            verification_count = 0
        else:
            action_type = "SUCCEEDED" if state != "SUCCEEDED" else "FAILED"
    elif random.random() < _IDV_NO_COMPLETED_AT_RATE:
        completed_at = None

    vals = [
        sql_str(event_type),
        sql_str(tenant),
        sql_str(event_name),
        sql_str(action_type),
        sql_str(_derived_uuid(_NS_INQUIRY, k)),
        sql_str(template),
        sql_str(env),
        "NULL" if completed_at is None else sql_str(_ms_to_dt64(completed_at)),
        sql_str(_ms_to_dt64(occurred)),
        sql_int(verification_count),
    ]
    return event_type, _IDV_COLS, "(" + ", ".join(vals) + ")"


# ---------------------------------------------------------------------------
# Table registry
# ---------------------------------------------------------------------------

TABLES = {
    "patient_audit_events":       _gen_patient_audit_row,
    "activity_events":            _gen_activity_row,
    "data_import_events":         _gen_data_import_row,
    "face_biometric_events":      _gen_face_biometric_row,
    "configuration_audit_events": _gen_config_audit_row,
    "photo_events":               _gen_photo_row,
    "hl7_outbound_events":        _gen_hl7_row,
    "locations":                  _gen_location_row,
    "idv_proofing_events_silver_mv": _gen_idv_row,
}

# Tables that live outside patient_secure, and tables generated only when named in --tables.
TABLE_DATABASES = {"idv_proofing_events_silver_mv": "icp_idv"}
OPT_IN_TABLES = {"idv_proofing_events_silver_mv"}

# Reference data, not event volume: one row per (tenant, location), whatever --rows says.
FIXED_ROWS = {"locations": len(_LOCATIONS)}


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def _validate_generators():
    """Check that every generator returns as many values as it has columns."""
    for name, gen_fn in TABLES.items():
        _event_type, cols, row = gen_fn()
        fields = _split_sql_values(row[1:-1])
        if len(fields) != len(cols):
            raise AssertionError(
                f"{name}: generator produces {len(fields)} fields "
                f"but cols tuple has {len(cols)}"
            )


# ---------------------------------------------------------------------------
# SQL splitting (handles nested brackets for arrays/maps/tuples)
# ---------------------------------------------------------------------------

def _split_sql_values(s: str) -> list:
    """Split a comma-separated list of SQL literals, ignoring commas inside quotes and
    inside (), [] or {}. A quote inside a string is written as two quotes ('')."""
    parts = []
    current = []
    in_quote = False
    depth = 0
    i = 0
    while i < len(s):
        c = s[i]
        if c == "'" and not in_quote:
            in_quote = True
            current.append(c)
        elif c == "'" and in_quote:
            if i + 1 < len(s) and s[i + 1] == "'":
                current.append("''")      # escaped quote: still inside the string
                i += 2
                continue
            in_quote = False
            current.append(c)
        elif not in_quote and c in "([{":
            depth += 1
            current.append(c)
        elif not in_quote and c in ")]}":
            depth -= 1
            current.append(c)
        elif c == "," and not in_quote and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(c)
        i += 1
    if current:
        parts.append("".join(current))
    return parts


# ---------------------------------------------------------------------------
# Output writers
# ---------------------------------------------------------------------------

def _report_progress(written: int, total: int, started_at: float) -> None:
    elapsed = time.monotonic() - started_at
    rows_per_sec = written / elapsed if elapsed > 0 else 0
    print(f"  {written / total * 100:5.1f}%  {written:>9,} / {total:,}  ({rows_per_sec:,.0f} rows/s)", flush=True)


def _insert_statement(table_name: str, cols: tuple, rows: list) -> str:
    database = TABLE_DATABASES.get(table_name, "patient_secure")
    values = ",\n    ".join(rows)
    return f"INSERT INTO {database}.{table_name} ({', '.join(cols)}) VALUES\n    {values};\n\n"


def write_sql(table_name: str, gen_fn, rows: int, batch_size: int, out_dir: str):
    """Write <out_dir>/<table_name>.sql. Each batch becomes one INSERT per column group, since
    an INSERT can only name one set of columns. Returns (path, elapsed_seconds)."""
    path = os.path.join(out_dir, f"{table_name}.sql")
    written = 0
    started_at = time.monotonic()
    report_every = max(batch_size, rows // 20)
    try:
        with open(path, "w") as f:
            while written < rows:
                batch = min(batch_size, rows - written)
                rows_by_cols = {}
                for _ in range(batch):
                    _event_type, cols, row = gen_fn()
                    rows_by_cols.setdefault(cols, []).append(row)
                for cols, row_list in rows_by_cols.items():
                    f.write(_insert_statement(table_name, cols, row_list))
                written += batch
                if written % report_every == 0 or written == rows:
                    _report_progress(written, rows, started_at)
    except OSError as e:
        try:
            os.remove(path)
        except OSError:
            pass
        raise RuntimeError(f"write_sql failed for {table_name}: {e}") from e
    return path, time.monotonic() - started_at


def _sql_val_to_csv(sql_val: str) -> str:
    """Convert a single SQL-formatted value to its CSV cell representation."""
    s = sql_val.strip()
    if s == "NULL":
        return r"\N"
    if s.startswith("'") and s.endswith("'") and len(s) >= 2:
        return s[1:-1].replace("''", "'")
    return s


class _CsvTarget:
    """One gzipped CSV file, for one event type."""

    def __init__(self, path, cols):
        self.path = path
        self.row_count = 0
        self._gz = gzip.open(path, "wt", newline="", encoding="utf-8")
        self._writer = csv.writer(self._gz, quoting=csv.QUOTE_MINIMAL)
        self._writer.writerow(cols)

    def write(self, values_str):
        sql_values = _split_sql_values(values_str[1:-1])
        self._writer.writerow([_sql_val_to_csv(v) for v in sql_values])
        self.row_count += 1

    def close(self):
        try:
            self._gz.close()
        except OSError:
            pass


def write_gzipped_csv(table_name: str, gen_fn, rows: int, out_dir: str):
    """Write one gzipped CSV per event type. Returns list of (path, row_count, elapsed_sec)."""
    started_at = time.monotonic()
    written = 0
    report_every = max(1000, rows // 20)
    targets = {}   # event type -> _CsvTarget
    try:
        while written < rows:
            event_type, cols, values_str = gen_fn()
            if event_type not in targets:
                path = os.path.join(out_dir, f"{table_name}__{event_type}.csv.gz")
                targets[event_type] = _CsvTarget(path, cols)
            targets[event_type].write(values_str)
            written += 1
            if written % report_every == 0 or written == rows:
                _report_progress(written, rows, started_at)
    except OSError as e:
        raise RuntimeError(f"write_gzipped_csv failed for {table_name}: {e}") from e
    finally:
        for target in targets.values():
            target.close()

    elapsed = time.monotonic() - started_at
    return [(t.path, t.row_count, elapsed) for t in targets.values()]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _build_parser():
    parser = argparse.ArgumentParser(description="Generate IPA ClickHouse load-test data")
    parser.add_argument("--rows",       type=int, default=1_000_000,
                        help="Rows per table (default: 1 000 000)")
    parser.add_argument("--batch-size", type=int, default=5_000,
                        help="INSERT batch size (default: 5 000)")
    parser.add_argument("--output-dir", type=str, default="./sql-output",
                        help="Output directory (default: ./sql-output)")
    parser.add_argument("--tables",     nargs="*", default=None,
                        help="Specific tables to generate (default: the 8 patient_secure tables, locations included; "
                             "idv_proofing_events_silver_mv, written to icp_idv, only when named)")
    parser.add_argument("--tenant-prefix", default="tenant_",
                        help="Tenant id prefix: tenants are <prefix>0001..<prefix>0050 (default: tenant_). "
                             "Use a distinct one to load beside earlier generated data.")
    parser.add_argument("--entity-pool", type=int, default=None,
                        help="Size of the shared entity space (tenant/patient/workflow/authenticator "
                             "keys reused across events). Default: rows/10, 100..200000. Smaller "
                             "means more cross-event matches per row.")
    parser.add_argument("--rows-map",   nargs="*", default=None, metavar="TABLE=N",
                        help="Per-table row overrides: TABLE=N ...")
    parser.add_argument("--format",     choices=["sql", "gzip-csv"], default="sql",
                        help="Output format: sql (default) or gzip-csv")
    parser.add_argument("--seed",       type=int, default=None,
                        help="RNG seed for row generation (pool generation always uses seed 42)")
    return parser


def _parse_rows_map(parser, entries):
    """Row counts per table: the fixed-size tables, then any TABLE=N overrides."""
    rows_map = dict(FIXED_ROWS)
    for entry in entries or []:
        if "=" not in entry:
            parser.error(f"--rows-map entries must be TABLE=N, got: {entry!r}")
        table, n = entry.split("=", 1)
        if table not in TABLES:
            parser.error(f"--rows-map unknown table {table!r}")
        try:
            rows_map[table] = int(n)
        except ValueError:
            parser.error(f"--rows-map row count must be integer, got: {n!r}")
        if rows_map[table] < 1:
            parser.error(f"--rows-map row count must be >= 1 for {table}")
    if rows_map.get("locations", 0) > FIXED_ROWS["locations"]:
        parser.error(f"--rows-map locations must be <= {FIXED_ROWS['locations']} "
                     "(one row per tenant and location id)")
    return rows_map


def _write_table(table_name, table_rows, args, summary):
    """Generate one table in the chosen format and add its (name, size_mb, seconds) to summary."""
    gen_fn = TABLES[table_name]
    if args.format == "sql":
        path, elapsed = write_sql(table_name, gen_fn, table_rows, args.batch_size, args.output_dir)
        size_mb = os.path.getsize(path) / 1_048_576
        summary.append((table_name, size_mb, elapsed))
        print(f"  → {path}  ({size_mb:.0f} MB, {elapsed:.1f}s)\n")
        return

    results = write_gzipped_csv(table_name, gen_fn, table_rows, args.output_dir)
    table_elapsed = results[-1][2] if results else 0
    for path, count, _ in results:
        size_mb = os.path.getsize(path) / 1_048_576
        event_type = os.path.basename(path)[len(table_name) + 2:].removesuffix(".csv.gz")
        print(f"  → {path}  ({count:,} rows, {size_mb:.1f} MB)")
        summary.append((f"{table_name}/{event_type}", size_mb, table_elapsed))
    print()


def _print_summary(summary, total_elapsed, output_dir):
    total_mb = sum(size_mb for _, size_mb, _ in summary)
    print("─" * 62)
    print(f"  {'table/event_type':<42}  {'size':>7}  {'time':>6}")
    print("─" * 62)
    for name, mb, sec in summary:
        print(f"  {name:<42}  {mb:>6.1f}M  {sec:>5.1f}s")
    print("─" * 62)
    print(f"  {'TOTAL':<42}  {total_mb:>6.1f}M  {total_elapsed:>5.1f}s")
    print()
    print("Load into ClickHouse:")
    print(f"  python load_clickhouse.py --host <host> --password <pw> --input-dir {output_dir}")


def main():
    parser = _build_parser()
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)
    try:
        set_tenant_prefix(args.tenant_prefix)
    except ValueError as e:
        parser.error(str(e))

    if args.rows < 1:
        parser.error("--rows must be >= 1")
    if args.batch_size < 1:
        parser.error("--batch-size must be >= 1")

    target_tables = args.tables if args.tables else [t for t in TABLES if t not in OPT_IN_TABLES]
    invalid = [t for t in target_tables if t not in TABLES]
    if invalid:
        parser.error(f"Unknown tables: {invalid}. Valid: {list(TABLES.keys())}")

    rows_map = _parse_rows_map(parser, args.rows_map)

    biggest = max([args.rows] + [n for t, n in rows_map.items() if t != "locations"])
    set_entity_pool(args.entity_pool if args.entity_pool else max(100, biggest // 10))

    try:
        _validate_generators()
    except AssertionError as e:
        print(f"ERROR: column count mismatch — {e}", file=sys.stderr)
        raise SystemExit(1)
    _reset_location_seq()   # validation drew a location row from the sequence

    try:
        os.makedirs(args.output_dir, exist_ok=True)
    except OSError as e:
        print(f"ERROR: cannot create output directory {args.output_dir!r}: {e}", file=sys.stderr)
        raise SystemExit(1)

    total_rows = sum(rows_map.get(t, args.rows) for t in target_tables)
    print(f"Generating {total_rows:,} rows across {len(target_tables)} tables → {args.output_dir}/ ({args.format})")
    print()

    started_at = time.monotonic()
    summary = []
    for table_name in target_tables:
        table_rows = rows_map.get(table_name, args.rows)
        print(f"→ {table_name}  ({table_rows:,} rows)")
        try:
            _write_table(table_name, table_rows, args, summary)
        except RuntimeError as e:
            print(f"  ERROR: {e}", flush=True)
            raise SystemExit(1)

    _print_summary(summary, time.monotonic() - started_at, args.output_dir)


if __name__ == "__main__":
    main()
