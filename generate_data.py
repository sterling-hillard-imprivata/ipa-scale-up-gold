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

_TENANTS   = [f"tenant_{i:04d}" for i in range(1, 51)]
# Location ids are UUID text, as in patient_secure.locations (00035). Each tenant
# owns a fixed slice of 40, so an event's location_id resolves in the locations
# join of activity_extract (tenant_id, location_id) = (tenant_id, id).
_LOCATIONS_PER_TENANT = 40
_LOCATIONS = [str(uuid.UUID(int=(0x10C << 96) | (i * 0x9E3779B97F4A7C15 % (1 << 96)))) for i in range(len(_TENANTS) * _LOCATIONS_PER_TENANT)]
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
# Range spans 2021 to 2026-12. Two views need both ends of it:
#   - inactive_patients (00045): activity older than now() minus 36 months (about Dec 2023)
#     makes a patient inactive, so events must predate that.
#   - face_biometric_enrollment_licenses (00050): counts only enrollments created on or
#     after 2025-01-01, so events must also postdate that.


def rand_ts() -> int:
    return random.randint(_TS_MIN_MS, _TS_MAX_MS)


def rand_ts_after(t: int) -> int:
    ceiling = min(t + 86_400_000, _TS_MAX_MS)
    return random.randint(t, max(t, ceiling))


def _ms_to_iso(ms: int) -> str:
    dt = datetime.datetime.utcfromtimestamp(ms / 1000)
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


def _mix(ns: int, k: int) -> str:
    return str(uuid.UUID(int=(ns << 96) | (k * 0x9E3779B97F4A7C15 % (1 << 96))))


def _pick_entity() -> int:
    return random.randrange(_entity_pool)


def _tenant_of(k: int) -> str:
    return _TENANTS[k % len(_TENANTS)]


def _patient_of(k: int) -> str:
    return _PATIENTS[k % len(_PATIENTS)]          # len(_PATIENTS) is a multiple of len(_TENANTS)


def _workflow_of(k: int) -> str:
    return _mix(1, k)


def _user_of(k: int) -> str:
    return _USERS[k % len(_USERS)]


def _authenticator_of(k: int) -> str:
    return _mix(2, k)


def _catalog_of(k: int, j: int) -> str:
    return _mix(3, k * 2 + j)


def _base_ts(k: int) -> int:
    """Deterministic point in the range, leaving a week of headroom at the end."""
    span = _TS_MAX_MS - _TS_MIN_MS - 7 * 86_400_000
    return _TS_MIN_MS + (k * 2_654_435_761) % span


def _near(k: int, max_offset_ms: int = 3_600_000) -> int:
    """A time shortly after the entity's base time (one workflow's events, one patient's visits)."""
    return min(_base_ts(k) + random.randint(0, max_offset_ms), _TS_MAX_MS)


def _after_or_before(k: int) -> int:
    """A deletion time for entity k: 10% fall before the base time (a deletion that precedes
    its enrollment, which 00050 counts like Snowflake V1.155), the rest 1 to 400 days after."""
    day = 86_400_000
    if random.random() < 0.10:
        t = _base_ts(k) - random.randint(1, 30) * day
    else:
        t = _base_ts(k) + random.randint(1, 400) * day
    return max(_TS_MIN_MS, min(t, _TS_MAX_MS))


def _maybe_empty_workflow(workflow_id: str) -> str:
    return "" if random.random() < _EMPTY_WORKFLOW_RATE else workflow_id


def _location_of(tenant_id: str) -> str:
    i = _TENANT_IDX[tenant_id] * _LOCATIONS_PER_TENANT
    return _LOCATIONS[i + random.randrange(_LOCATIONS_PER_TENANT)]


# ---------------------------------------------------------------------------
# SQL formatters
# ---------------------------------------------------------------------------

def ch_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _s(v):
    return "NULL" if v is None else ch_str(str(v))


def _i(v):
    return "NULL" if v is None else str(int(v))


def _f(v):
    return "NULL" if v is None else f"{v:.4f}"


def _b(v):
    return "NULL" if v is None else ("1" if v else "0")


def _arr_s(vals):
    return "[" + ", ".join(ch_str(v) for v in vals) + "]"


def _arr_id_tuples(pairs):
    if not pairs:
        return "[]"
    return "[" + ", ".join(f"({ch_str(t)}, {ch_str(v)})" for t, v in pairs) + "]"


def _arr_act_matches(matches):
    """Array(Tuple(patientId String, identifiers Array(Tuple(tag String, value String)), matchingScore Float32))"""
    if not matches:
        return "[]"
    items = []
    for pid, ids, score in matches:
        items.append(f"({ch_str(pid)}, {_arr_id_tuples(ids)}, {_f(score)})")
    return "[" + ", ".join(items) + "]"


def _arr_bio_matches(matches):
    """Array(Tuple(userId String, authenticatorId String, catalogId String, matchingScore Float32))"""
    if not matches:
        return "[]"
    return "[" + ", ".join(f"({ch_str(u)}, {ch_str(a)}, {ch_str(c)}, {_f(s)})" for u, a, c, s in matches) + "]"


def _map_ss(d):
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
        _f(quality), _f(threshold), _map_ss({}),
        _f(liveness_prob), _f(liveness_thr),
        _f(realness_prob), _f(realness_thr),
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
        _f(round(random.uniform(0.0, 1.0), 4)),   # brightness
        _f(round(random.uniform(0.0, 0.3), 4)),   # brightPixelPct
        _f(round(random.uniform(0.0, 0.3), 4)),   # darkPixelPct
        _f(round(random.uniform(100, 400), 2)),    # faceWidth
        _f(round(random.uniform(100, 400), 2)),    # faceHeight
        _f(round(random.betavariate(4, 1.5), 4)), # sharpness — skewed high
        _f(round(random.uniform(-10, 10), 4)),     # frontality (rotation angle)
        _b(random.random() > 0.1),
        _arr_s([]),
        _f(round(random.betavariate(5, 1.5), 4)), # acceptability — skewed high
        _f(round(random.uniform(0.0, 0.1), 4)),   # maskProbability — usually low
        _f(round(random.uniform(-5.0, 5.0), 4)),  # faceRollAngle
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


def _gen_patient_audit_row():
    event_type = random.choices(_PAT_AUDIT_TYPES, cum_weights=_PAT_AUDIT_CUM_WEIGHTS, k=1)[0]
    k          = _pick_entity()
    tenant     = _tenant_of(k)
    patient    = _patient_of(k)

    if event_type == "PatientCreation":
        # Shares (tenant, workflow) with the PreEnrollIdentification of the same k.
        ts = _near(k)
        m  = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts,
                            _maybe_empty_workflow(_workflow_of(k)))
        vals = m + [
            _s(patient),
            _s(random.choice(["White", "Black", "Asian", "Other", None])),
            _s(_rand_date()),
            _s(random.choice(_SEXES)),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _arr_id_tuples(_rand_identifiers()),
            _s(_rand_uuid()),
            _s(random.choice(_ASSURANCE_LEVELS)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
        ]
    elif event_type == "PatientSearch":
        ts  = _near(k, 30 * 86_400_000)
        m   = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts)
        ids = [random.choice(_PATIENTS) for _ in range(random.randint(0, 5))]
        vals = m + [
            _arr_s(ids),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(_location_of(tenant)),
        ]
    elif event_type == "PatientRead":
        ts = _near(k, 30 * 86_400_000)
        m  = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts)
        vals = m + [
            _s(patient),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _arr_id_tuples(_rand_identifiers()),
            _s(_location_of(tenant)),
        ]
    elif event_type == "PatientDeletion":
        # Same (tenant, patient) as the creation of k, so audit_extract can restore the
        # original enrollment source; usually after it, occasionally before.
        ts = _after_or_before(k)
        m  = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts)
        deleted_by = "Data retention policy" if random.random() < 0.10 else random.choice(_USERS)
        vals = m + [
            _s(patient),
            _s(deleted_by),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _arr_id_tuples(_rand_identifiers()),
            _s(_location_of(tenant)),
        ]
    elif event_type == "ConsentSaved":
        ts = _near(k)
        m  = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts)
        vals = m + [
            _s(_rand_uuid()),
            _s(random.choice(_FIRST_NAMES)),
            _s(random.choice(_LAST_NAMES)),
            _s(f"{random.choice(_FIRST_NAMES).lower()}@example.com"),
            _b(True),
            _b(random.random() > 0.1),
            _s(f"v{random.randint(1, 5)}.{random.randint(0, 9)}"),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(_location_of(tenant)),
        ]
    else:  # PatientUpdate
        ts        = _near(k, 30 * 86_400_000)
        demo_type = random.choices(_UPDATE_DEMOGRAPHIC_TYPES, weights=_UPDATE_DEMOGRAPHIC_WEIGHTS, k=1)[0]
        # A ReEnrollment update shares (tenant, workflow) with the face Enrollment of k (arm 7).
        workflow  = _workflow_of(k) if demo_type == "ReEnrollment" else None
        m = _metadata_vals(tenant, event_type, event_type, "patient-audit-service", ts, workflow)
        vals = m + [
            _s(patient),
            _s(demo_type),
            _s(_rand_uuid()[:12]),
            _s(_rand_uuid()[:12]),
            _b(random.random() > 0.5),
            _arr_id_tuples(_rand_identifiers()),
            _i(rand_ts_after(ts)),
            _s(random.choice(_USERS)),
            _s(_location_of(tenant)),
        ]

    cols = _PAT_AUDIT_COL_MAP[event_type]
    return event_type, cols, "(" + ", ".join(vals) + ")"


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


def _act_matches(k, n_max=3):
    """Matches for entity k: the patient of k first (so identification activity attaches to a
    patient of this tenant), then random others."""
    n = random.randint(0, n_max)
    out = []
    for i in range(n):
        pid = _patient_of(k) if i == 0 else random.choice(_PATIENTS)
        out.append((pid, _rand_identifiers(1), round(random.uniform(0.6, 1.0), 4)))
    return out


def _gen_activity_row():
    event_type = random.choices(_ACTIVITY_TYPES, cum_weights=_ACTIVITY_CUM_WEIGHTS, k=1)[0]
    k          = _pick_entity()
    tenant     = _tenant_of(k)
    patient    = _patient_of(k)

    if event_type == "PreEnrollIdentification":
        # Shares (tenant, workflow) with the PatientCreation of k. About a quarter find a
        # match (SuccessWithDuplicateFound / DuplicateFound); the rest have none ('').
        ts             = _near(k)
        m              = _metadata_vals(tenant, event_type, event_type, "activity-service", ts,
                                        _maybe_empty_workflow(_workflow_of(k)))
        id_tag, id_val = random.choice(_IDENTIFIER_TAGS), _rand_uuid()[:8]
        has_match      = random.random() < 0.25
        vals = m + [
            _s(_rand_date()),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
            _s(id_tag),
            _s(id_val),
            _s(random.choice(_PATIENTS) if has_match else ""),
            _arr_id_tuples(_rand_identifiers(1) if has_match else []),
            _f(round(random.uniform(0.6, 1.0), 4) if has_match else 0.0),
        ]
    elif event_type == "Identification":
        ts      = _near(k, 30 * 86_400_000)
        m       = _metadata_vals(tenant, event_type, event_type, "activity-service", ts,
                                 _maybe_empty_workflow(_rand_uuid()))
        matches = _act_matches(k)
        vals = m + [
            _arr_act_matches(matches),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _s(_rand_date()),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
        ]
    elif event_type == "Verification":
        ts             = _near(k, 30 * 86_400_000)
        m              = _metadata_vals(tenant, event_type, event_type, "activity-service", ts,
                                        _maybe_empty_workflow(_rand_uuid()))
        id_tag, id_val = random.choice(_IDENTIFIER_TAGS), _rand_uuid()[:8]
        matched        = random.random() < 0.85
        vals = m + [
            _s(patient),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
            _s(id_tag),
            _s(id_val),
            _s(patient if matched else ""),
            _arr_id_tuples(_rand_identifiers(1) if matched else []),
            _f(round(random.uniform(0.6, 1.0), 4) if matched else 0.0),
        ]
    elif event_type == "DemographicIdentification":
        ts         = _near(k, 30 * 86_400_000)
        m          = _metadata_vals(tenant, event_type, event_type, "activity-service", ts,
                                    _maybe_empty_workflow(_rand_uuid()))
        demo_types = random.sample(_DEMOGRAPHIC_TYPES, random.randint(1, 3))
        matched    = random.random() < 0.8
        vals = m + [
            _arr_s(demo_types),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
            _s(patient if matched else ""),
            _arr_id_tuples(_rand_identifiers(1) if matched else []),
            _f(round(random.uniform(0.6, 1.0), 4) if matched else 0.0),
        ]
    elif event_type == "PreDemographicsUpdateVerification":
        ts             = _near(k, 30 * 86_400_000)
        m              = _metadata_vals(tenant, event_type, event_type, "activity-service", ts)
        id_tag, id_val = random.choice(_IDENTIFIER_TAGS), _rand_uuid()[:8]
        vals = m + [
            _s(patient),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(id_tag),
            _s(id_val),
            _s(patient),
            _arr_id_tuples(_rand_identifiers(1)),
            _f(round(random.uniform(0.6, 1.0), 4)),
        ]
    elif event_type == "EmergencySearch":
        ts      = _near(k, 30 * 86_400_000)
        m       = _metadata_vals(tenant, event_type, event_type, "activity-service", ts,
                                 _maybe_empty_workflow(_rand_uuid()))
        matches = _act_matches(k)
        vals = m + [
            _arr_act_matches(matches),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(random.choice(_PATIENT_SOURCES)),
            _s(_location_of(tenant)),
        ]
    else:  # WorkflowStarted
        ts = _near(k)
        m  = _metadata_vals(tenant, event_type, event_type, "activity-service", ts)
        vals = m + [
            _s(random.choice(_WORKFLOWS)),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
        ]

    cols = _ACT_COL_MAP[event_type]
    return event_type, cols, "(" + ", ".join(vals) + ")"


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
    k      = _pick_entity()
    tenant = _tenant_of(k)
    ts     = _near(k, 30 * 86_400_000)
    m      = _metadata_vals(tenant, "DataImportProcessingResult", "DataImportProcessingResult", "data-import-service", ts)
    result = random.choice(_IMPORT_RESULTS)
    detail = "Duplicate patient record detected" if result == "DUPLICATE" else ""
    vals   = m + [
        _s(_rand_uuid()),
        _s(_patient_of(k)),
        _arr_id_tuples(_rand_identifiers(random.randint(1, 4))),
        _s(result),
        _s(detail),
        _s(_rand_uuid()),
        _i(rand_ts_after(ts)),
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
        _s(_rand_uuid()[:16]),
        _s(random.choice(_DEVICE_NAMES)),
        str(random.choice([15, 24, 30])),
        str(random.randint(480, 1080)),
        str(random.randint(640, 1920)),
    ]


def _gen_face_biometric_row():
    event_type = random.choices(_FACE_BIO_TYPES, cum_weights=_FACE_BIO_CUM_WEIGHTS, k=1)[0]
    k          = _pick_entity()
    tenant     = _tenant_of(k)

    if event_type == "Enrollment":
        # (tenant, user, authenticator, catalog) is what 00050 matches deletions on; the
        # workflow is shared with a ReEnrollment PatientUpdate of the same k (arm 7).
        ts = _near(k)
        m  = _metadata_vals(tenant, event_type, event_type, "face-biometric-service", ts,
                            _maybe_empty_workflow(_workflow_of(k)))
        vals = m + [
            _s(_user_of(k)),
            _s(_authenticator_of(k)),
            _s(_catalog_of(k, random.randint(0, 1))),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(_rand_uuid()),
            # ActiveTenants (00045) needs source = 'patient'; a minority use another source
            # so the Registrar mapping of ReEnrollment (arm 7) is exercised too.
            _s("patient" if random.random() < 0.85 else "registrar"),
        ] + _device_vals() + _analysis_result_vals()
    elif event_type == "Identification":
        ts      = _near(k, 30 * 86_400_000)
        m       = _metadata_vals(tenant, event_type, event_type, "face-biometric-service", ts)
        n       = random.randint(0, 3)
        matches = [(_rand_uuid(), _rand_uuid(), _rand_uuid(), round(random.uniform(0.6, 1.0), 4)) for _ in range(n)]
        vals = m + [
            _arr_bio_matches(matches),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
        ] + _device_vals() + _analysis_result_vals()
    elif event_type == "Verification":
        ts = _near(k, 30 * 86_400_000)
        m  = _metadata_vals(tenant, event_type, event_type, "face-biometric-service", ts)
        vals = m + [
            _s(_user_of(k)),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _s(_user_of(k)),
            _s(_authenticator_of(k)),
            _s(_catalog_of(k, random.randint(0, 1))),
            _f(round(random.uniform(0.6, 1.0), 4)),
        ] + _device_vals() + _analysis_result_vals()
    elif event_type == "Deletion":
        # Same identifiers as an Enrollment of k. A deletion removes one catalog, so a user
        # enrolled in two catalogs is only fully deleted once both are deleted (00050).
        ts = _after_or_before(k)
        m  = _metadata_vals(tenant, event_type, event_type, "face-biometric-service", ts)
        vals = m + [
            _s(_user_of(k)),
            _s(_authenticator_of(k)),
            _s(_catalog_of(k, random.randint(0, 1))),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
        ]
    else:  # AnalysisResult
        ts = _near(k, 30 * 86_400_000)
        m  = _metadata_vals(tenant, event_type, event_type, "face-biometric-service", ts)
        vals = m + _analysis_result_vals()

    cols = _FB_COL_MAP[event_type]
    return event_type, cols, "(" + ", ".join(vals) + ")"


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


def _gen_config_audit_row():
    tenant = random.choice(_TENANTS)
    ts     = rand_ts()
    m      = _metadata_vals(tenant, "ConfigurationSnapshot", "ConfigurationSnapshot", "configuration-audit-service", ts)
    action = random.choice(_CONFIG_ACTIONS)
    name   = random.choice(_CONFIG_NAMES)
    if name == _SETTINGS_NAME:
        # Snapshots change over time (the view takes the latest per tenant); one in ten
        # carries no retention value, which leaves the tenant on the 36-month default.
        if random.random() < 0.10:
            value = '{"Settings": {}}'
        else:
            months = random.choice(_RETENTION_MONTHS)
            value  = f'{{"Settings": {{"minimumDataRetentionPeriod": {{"Value": {months}}}}}}}'
    elif "threshold" in name or "minimum" in name:
        value = str(round(random.uniform(0.5, 0.99), 4))
    else:
        value = str(random.randint(1, 100))
    vals   = m + [
        _s(name),
        _s(value),
        _s(action),
        _i(rand_ts_after(ts)),
        _s(random.choice(_USERS)),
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


def _gen_photo_row():
    event_type = random.choices(_PHOTO_TYPES, cum_weights=_PHOTO_CUM_WEIGHTS, k=1)[0]
    k          = _pick_entity()
    tenant     = _tenant_of(k)
    ts         = _near(k, 30 * 86_400_000)
    m          = _metadata_vals(tenant, event_type, event_type, "photo-service", ts)

    if event_type == "PhotoAdded":
        vals = m + [
            _s(_patient_of(k)),
            _s(_rand_uuid()),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
        ]
    else:  # PhotoUpdated
        vals = m + [
            _s(_patient_of(k)),
            _s(random.choice(_USERS)),
            _s(_ms_to_iso(ts)),
            _i(rand_ts_after(ts)),
            _arr_id_tuples(_rand_identifiers(random.randint(0, 2))),
        ]

    cols = _PHOTO_COL_MAP[event_type]
    return event_type, cols, "(" + ", ".join(vals) + ")"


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
    k         = _pick_entity()
    tenant    = _tenant_of(k)
    ts        = _near(k, 30 * 86_400_000)
    m         = _metadata_vals(tenant, "PhotoUpload", "PhotoUpload", "hl7-outbound-service", ts)
    ts_upd    = rand_ts_after(ts)
    errored   = random.random() < 0.05
    processed = (not errored) and random.random() > 0.02
    # hl7_outbound_summary (00049) counts a row as unsent when the sent timestamp IS NULL and
    # it is not processed, so an unsent row carries NULL, not 0.
    hl7_sent  = rand_ts_after(ts_upd) if processed else None
    vals = m + [
        _s(_rand_uuid()),
        _i(random.randrange(0, 10_000_000, 100)),
        _i(ts),
        _i(ts_upd),
        _b(errored),
        _i(hl7_sent),
        _s(random.choice(_USERS)),
        _s(_patient_of(k)),
        _b(processed),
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
    created = _ms_to_iso(_TS_MIN_MS + (i % 1000) * 86_400_000)   # 2021-01 to 2023-09
    created = created.replace("T", " ").replace("Z", ".000000000")
    archived = i % 17 == 0
    modified = i % 5 == 0
    vals = [
        _s(tenant),
        _s(_LOCATIONS[i]),
        _s(f"ext-{i:05d}") if i % 3 else "NULL",
        _s(f"{random.choice(_LOCATION_NAMES)} {i % _LOCATIONS_PER_TENANT + 1}"),
        _s(f'{{"timezone": "America/New_York", "floor": {i % 9}}}'),
        _b(archived),
        _s("ipa-import"),
        _s(created),
        _s("ipa-import") if modified else "NULL",
        _s(created) if modified else "NULL",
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


def _ms_to_dt64(ms: int) -> str:
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


def _gen_idv_row():
    k        = _pick_entity()
    tenant   = _tenant_of(k)
    occurred = _near(k, 30 * 86_400_000)
    template = random.choices(_IDV_TEMPLATES, _IDV_TEMPLATE_WEIGHTS)[0]
    env      = "sandbox" if random.random() < _IDV_SANDBOX_RATE else "prod"
    state    = random.choices(_IDV_FINAL_STATES, _IDV_FINAL_WEIGHTS)[0]
    event_type, event_name, action_type = "inquiryCompleted", f"inquiry:{state}", state
    completed, verifications = occurred, random.randint(1, 3)
    if random.random() < _IDV_NOISE_RATE:
        # each variant fails one clause of the finished-inquiry predicate
        variant = random.choice(["created", "no_verification", "mismatched_state"])
        if variant == "created":
            event_type, event_name, action_type, completed = "inquiryCreated", "inquiry:CREATED", "CREATED", None
        elif variant == "no_verification":
            verifications = 0
        else:
            action_type = "SUCCEEDED" if state != "SUCCEEDED" else "FAILED"
    elif random.random() < 0.2:
        completed = None    # the view falls back to occurred_at
    vals = [
        _s(event_type), _s(tenant), _s(event_name), _s(action_type),
        _s(_mix(4, k)), _s(template), _s(env),
        "NULL" if completed is None else _s(_ms_to_dt64(completed)),
        _s(_ms_to_dt64(occurred)),
        _i(verifications),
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
    for name, gen_fn in TABLES.items():
        _event_type, cols, row = gen_fn()
        fields = _split_sql_values(row.strip("()"))
        if len(fields) != len(cols):
            raise AssertionError(
                f"{name}: generator produces {len(fields)} fields "
                f"but cols tuple has {len(cols)}"
            )


# ---------------------------------------------------------------------------
# SQL splitting (handles nested brackets for arrays/maps/tuples)
# ---------------------------------------------------------------------------

def _split_sql_values(s: str) -> list:
    parts    = []
    in_quote = False
    depth    = 0
    buf      = []
    i        = 0
    while i < len(s):
        c = s[i]
        if c == "'" and not in_quote:
            in_quote = True
            buf.append(c)
        elif c == "'" and in_quote:
            if i + 1 < len(s) and s[i + 1] == "'":
                buf.append("''")
                i += 2
                continue
            in_quote = False
            buf.append(c)
        elif not in_quote and c in "([{":
            depth += 1
            buf.append(c)
        elif not in_quote and c in ")]}":
            depth -= 1
            buf.append(c)
        elif c == "," and not in_quote and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(c)
        i += 1
    if buf:
        parts.append("".join(buf))
    return parts


# ---------------------------------------------------------------------------
# Output writer
# ---------------------------------------------------------------------------

def write_sql(table_name: str, gen_fn, rows: int, batch_size: int, out_dir: str):
    path         = os.path.join(out_dir, f"{table_name}.sql")
    written      = 0
    t0           = time.monotonic()
    report_every = max(batch_size, rows // 20)
    try:
        with open(path, "w") as f:
            while written < rows:
                chunk   = min(batch_size, rows - written)
                by_cols = {}
                for _ in range(chunk):
                    _event_type, cols, row = gen_fn()
                    by_cols.setdefault(cols, []).append(row)
                for cols, row_list in by_cols.items():
                    col_list = ", ".join(cols)
                    values   = ",\n    ".join(row_list)
                    f.write(f"INSERT INTO {TABLE_DATABASES.get(table_name, 'patient_secure')}.{table_name} ({col_list}) VALUES\n    {values};\n\n")
                written += chunk
                if written % report_every == 0 or written == rows:
                    elapsed = time.monotonic() - t0
                    rps     = written / elapsed if elapsed > 0 else 0
                    pct     = written / rows * 100
                    print(f"  {pct:5.1f}%  {written:>9,} / {rows:,}  ({rps:,.0f} rows/s)", flush=True)
    except OSError as e:
        try:
            os.remove(path)
        except OSError:
            pass
        raise RuntimeError(f"write_sql failed for {table_name}: {e}") from e
    return path, time.monotonic() - t0


def _sql_val_to_csv(sql_val: str) -> str:
    """Convert a single SQL-formatted value to its CSV cell representation."""
    s = sql_val.strip()
    if s == "NULL":
        return r"\N"
    if s.startswith("'") and s.endswith("'") and len(s) >= 2:
        return s[1:-1].replace("''", "'")
    return s


def write_gzipped_csv(table_name: str, gen_fn, rows: int, out_dir: str):
    """Write one gzipped CSV per event type. Returns list of (path, row_count, elapsed_sec)."""
    t0           = time.monotonic()
    written      = 0
    report_every = max(1000, rows // 20)
    # event_type -> [gz_file, csv.writer, row_count]
    handles = {}
    paths   = {}
    try:
        while written < rows:
            event_type, cols, val_str = gen_fn()
            if event_type not in handles:
                path = os.path.join(out_dir, f"{table_name}__{event_type}.csv.gz")
                paths[event_type] = path
                gz     = gzip.open(path, "wt", newline="", encoding="utf-8")
                writer = csv.writer(gz, quoting=csv.QUOTE_MINIMAL)
                writer.writerow(cols)
                handles[event_type] = [gz, writer, 0]
            entry    = handles[event_type]
            csv_vals = [_sql_val_to_csv(v) for v in _split_sql_values(val_str[1:-1])]
            entry[1].writerow(csv_vals)
            entry[2] += 1
            written  += 1
            if written % report_every == 0 or written == rows:
                elapsed = time.monotonic() - t0
                rps     = written / elapsed if elapsed > 0 else 0
                pct     = written / rows * 100
                print(f"  {pct:5.1f}%  {written:>9,} / {rows:,}  ({rps:,.0f} rows/s)", flush=True)
    except OSError as e:
        raise RuntimeError(f"write_gzipped_csv failed for {table_name}: {e}") from e
    finally:
        for entry in handles.values():
            try:
                entry[0].close()
            except OSError:
                pass

    elapsed = time.monotonic() - t0
    return [(paths[et], entry[2], elapsed) for et, entry in handles.items()]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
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

    rows_map = dict(FIXED_ROWS)
    if args.rows_map:
        for entry in args.rows_map:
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
    if "locations" in rows_map and rows_map["locations"] > FIXED_ROWS["locations"]:
        parser.error(f"--rows-map locations must be <= {FIXED_ROWS['locations']} "
                     "(one row per tenant and location id)")

    biggest = max([args.rows] + [n for t, n in rows_map.items() if t != "locations"])
    set_entity_pool(args.entity_pool if args.entity_pool else max(100, biggest // 10))
    _reset_location_seq()

    try:
        _validate_generators()
        _reset_location_seq()
    except AssertionError as e:
        print(f"ERROR: column count mismatch — {e}", file=sys.stderr)
        raise SystemExit(1)

    try:
        os.makedirs(args.output_dir, exist_ok=True)
    except OSError as e:
        print(f"ERROR: cannot create output directory {args.output_dir!r}: {e}", file=sys.stderr)
        raise SystemExit(1)

    total_rows = sum(rows_map.get(t, args.rows) for t in target_tables)
    print(f"Generating {total_rows:,} rows across {len(target_tables)} tables → {args.output_dir}/ ({args.format})")
    print()

    total_start = time.monotonic()
    summary     = []

    for table_name in target_tables:
        gen_fn     = TABLES[table_name]
        table_rows = rows_map.get(table_name, args.rows)
        print(f"→ {table_name}  ({table_rows:,} rows)")
        try:
            if args.format == "sql":
                path, elapsed = write_sql(table_name, gen_fn, table_rows, args.batch_size, args.output_dir)
                size_mb = os.path.getsize(path) / 1_048_576
                summary.append((table_name, size_mb, elapsed))
                print(f"  → {path}  ({size_mb:.0f} MB, {elapsed:.1f}s)\n")
            else:  # gzip-csv
                results = write_gzipped_csv(table_name, gen_fn, table_rows, args.output_dir)
                total_elapsed_table = results[-1][2] if results else 0
                for path, count, _ in results:
                    size_mb    = os.path.getsize(path) / 1_048_576
                    event_type = os.path.basename(path)[len(table_name) + 2:].removesuffix(".csv.gz")
                    print(f"  → {path}  ({count:,} rows, {size_mb:.1f} MB)")
                    summary.append((f"{table_name}/{event_type}", size_mb, total_elapsed_table))
                print()
        except RuntimeError as e:
            print(f"  ERROR: {e}", flush=True)
            raise SystemExit(1)

    total_elapsed = time.monotonic() - total_start
    total_mb      = sum(s for _, s, _ in summary)

    print("─" * 62)
    print(f"  {'table/event_type':<42}  {'size':>7}  {'time':>6}")
    print("─" * 62)
    for name, mb, sec in summary:
        print(f"  {name:<42}  {mb:>6.1f}M  {sec:>5.1f}s")
    print("─" * 62)
    print(f"  {'TOTAL':<42}  {total_mb:>6.1f}M  {total_elapsed:>5.1f}s")
    print()
    print("Load into ClickHouse:")
    print(f"  python load_clickhouse.py --host <host> --password <pw> --input-dir {args.output_dir}")


if __name__ == "__main__":
    main()
