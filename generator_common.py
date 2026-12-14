"""Shared building blocks for the IPA data generator: the fake-data pools, the entity model that
correlates rows across tables, timestamp helpers and the SQL value formatters. The per-table
generators are in table_generators.py and the command line is in generate_data.py; the module
docstring there explains the migration numbers that comments refer to."""

import base64
import datetime
import random
import re
import uuid

import ipa_profile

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
_NS_IMPORT_JOB = 5


def _derived_uuid(namespace: int, n: int) -> str:
    """A UUID that depends only on (namespace, n)."""
    return str(uuid.UUID(int=(namespace << 96) | (n * _SPREAD % (1 << 96))))


_TENANTS   = [f"tenant_{i:04d}" for i in range(1, 51)]
# Location ids are UUID text, as in patient_secure.locations (00035). Each tenant
# owns a fixed slice of 40, so an event's location_id resolves in the locations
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
    if _active is not None:
        return _TENANTS[_active.tenant_index(k)]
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
    if _active is not None:
        return _active.base_ts(k)
    span = _TS_MAX_MS - _TS_MIN_MS - 7 * DAY_MS
    return _TS_MIN_MS + (k * _TS_SPREAD) % span


def _near(k: int, max_offset_ms: int = 3_600_000) -> int:
    """A time shortly after the entity's base time (one workflow's events, one patient's visits)."""
    return min(_base_ts(k) + random.randint(0, max_offset_ms), _TS_MAX_MS)


def _deletion_ts(k: int) -> int:
    """A deletion time for entity k: 10% fall 1 to 30 days before its base time (a deletion
    that precedes its enrollment, which 00050 keeps, as Snowflake V1.155 did); the rest fall
    1 to 400 days after. In profile mode the delay after the base time follows the real
    distribution (most deletions land the same day) and a deletion before creation occurs at
    the profile's rate."""
    if _active is not None:
        if random.random() < _active.deletion_before_creation:
            t = _base_ts(k) - random.randint(1, 30) * DAY_MS
        else:
            # An hour past the base time keeps the deletion after the creation's own offset.
            t = _base_ts(k) + 3_600_000 + _active.deletion_delay_ms() + random.randint(0, DAY_MS - 1)
        return max(_TS_MIN_MS, min(t, _TS_MAX_MS))
    if random.random() < 0.10:
        t = _base_ts(k) - random.randint(1, 30) * DAY_MS
    else:
        t = _base_ts(k) + random.randint(1, 400) * DAY_MS
    return max(_TS_MIN_MS, min(t, _TS_MAX_MS))


def _maybe_empty_workflow(workflow_id: str, table: str = None) -> str:
    """workflow_id, or '' for the few events the source leaves without one. Profile mode needs
    the source table, whose real empty-workflow rate differs a lot between tables."""
    if _active is not None:
        if table is None:
            raise ValueError("profile mode needs the source table to look up its empty-workflow rate")
        return "" if random.random() < _active.empty_workflow_rate(table) else workflow_id
    return "" if random.random() < _EMPTY_WORKFLOW_RATE else workflow_id


def _location_of(tenant_id: str, table: str = None):
    """A location the tenant owns. In profile mode most events carry none (None) and most
    tenants own none; `table` is the source table whose real null-location rate applies."""
    if _active is not None:
        if table is None:
            raise ValueError("profile mode needs the source table to look up its null-location rate")
        owned = _active.location_range(_TENANT_IDX[tenant_id])
        if owned is None or random.random() >= _active.location_probability(table):
            return None
        first, count = owned
        return _LOCATIONS[first + random.randrange(count)]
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
    """Array(Tuple(patientId String,
                   identifiers Array(Tuple(tag String, value String)),
                   matchingScore Float32))"""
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
    items = [f"({ch_str(user)}, {ch_str(authenticator)}, {ch_str(catalog)}, {sql_float(score)})"
             for user, authenticator, catalog, score in matches]
    return "[" + ", ".join(items) + "]"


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


# The source table of the real data that each (Bronze table, event type) corresponds to. Variants
# with no counterpart (WorkflowStarted, photo events) are absent: profile mode leaves them as built in.
_SOURCE_TABLE = {
    ("patient_audit_events", "PatientCreation"): "patient_audit_creations",
    ("patient_audit_events", "PatientDeletion"): "patient_audit_deletions",
    ("patient_audit_events", "PatientRead"): "patient_audit_reads",
    ("patient_audit_events", "PatientSearch"): "patient_audit_searches",
    ("patient_audit_events", "PatientUpdate"): "patient_audit_updates",
    ("patient_audit_events", "ConsentSaved"): "patient_audit_consent_saves",
    ("activity_events", "Identification"): "activity_identifications",
    ("activity_events", "Verification"): "activity_verifications",
    ("activity_events", "PreEnrollIdentification"): "activity_pre_enroll_identifications",
    ("activity_events", "DemographicIdentification"): "activity_demographic_identifications",
    ("activity_events", "EmergencySearch"): "activity_emergency_searches",
    ("activity_events", "PreDemographicsUpdateVerification"): "activity_pre_demographics_update_verifications",
    ("face_biometric_events", "Enrollment"): "face_biometric_enrollments",
    ("face_biometric_events", "Identification"): "face_biometric_identifications",
    ("face_biometric_events", "Verification"): "face_biometric_verifications",
    ("face_biometric_events", "Deletion"): "face_biometric_deletions",
    ("face_biometric_events", "AnalysisResult"): "face_biometric_paravision_face_analyze_results",
    ("configuration_audit_events", "ConfigurationSnapshot"): "configuration_audit",
    ("data_import_events", "DataImportProcessingResult"): "data_import_processing_result",
    ("hl7_outbound_events", "PhotoUpload"): "hl7_outbound_photo_uploads",
}


def source_table(bronze_table, event_type):
    """The real-data table behind this event variant, or None when the profile has none."""
    return _SOURCE_TABLE.get((bronze_table, event_type))


def _metadata_vals(tenant_id, event_name, action_type, service, occurred_at, workflow_id=None, table=None):
    """workflow_id None draws a fresh random workflow; pass '' or a shared id to control it.
    `table` is the real-data table of the event (see source_table); in profile mode it supplies
    the version, event name, service name and whether the actor is empty, as the real events have."""
    if _active is not None and table is not None:
        version, event_name, service, empty_actor = _active.message_metadata(table)
        actor = "" if empty_actor else random.choice(_USERS)
        return [
            ch_str(version),
            ch_str(_rand_uuid()),
            ch_str(tenant_id),
            ch_str(actor),
            ch_str(event_name),
            ch_str(action_type),
            str(occurred_at),
            ch_str(_rand_uuid() if workflow_id is None else workflow_id),
            ch_str(service),
        ]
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


_null_column_cache = {}


def _null_column_indexes(table, columns):
    """[(index in `columns`, rate)] of the columns of this variant that the real data leaves empty
    at some rate. A column matches on its name without the variant prefix, ignoring case and
    underscores (enrollment_createdAt <-> created_at)."""
    key = (table, columns)
    if key not in _null_column_cache:
        rates = {c.replace("_", ""): r for c, r in _active.null_rates(table).items() if r > 0}
        found = []
        for i, col in enumerate(columns):
            if i < len(_METADATA_COLS):
                continue
            bare = col.split("_", 1)[1] if "_" in col else col
            rate = rates.get(bare.replace("_", "").lower())
            if rate is not None:
                found.append((i, rate))
        _null_column_cache[key] = found
    return _null_column_cache[key]


def finish_row(bronze_table, event_type, columns, vals):
    """The (event type, columns, "(v1, v2, ...)") a row generator returns. In profile mode the
    columns the real data leaves empty are set to NULL at the real rate."""
    table = source_table(bronze_table, event_type) if _active is not None else None
    if table is not None:
        for i, rate in _null_column_indexes(table, columns):
            if random.random() < rate:
                vals[i] = "NULL"
    return event_type, columns, "(" + ", ".join(vals) + ")"


def _match_score():
    """Confidence of a face or identifier match: 0.6 to 1.0."""
    return round(random.uniform(0.6, 1.0), 4)


def _rand_identifiers(n=None):
    if _active is not None:
        return _profile_identifiers(n)
    n = n if n is not None else random.randint(1, 3)
    tags = random.sample(_IDENTIFIER_TAGS, min(n, len(_IDENTIFIER_TAGS)))
    return [(tag, _rand_uuid()[:8]) for tag in tags]


# ---------------------------------------------------------------------------
# Profile mode
#
# apply_profile() reshapes the shared pools to follow a profile of the real data (see
# ipa_profile.py); clear_profile() restores the built-in pools. Like set_tenant_prefix, both
# change the module's lists in place, so modules that imported them see the change. Code that
# needs a different value in profile mode asks active_profile() at call time.
# ---------------------------------------------------------------------------

_active = None
_LEGACY_LOCATIONS = list(_LOCATIONS)
_LEGACY_TS = (_TS_MIN_MS, _TS_MAX_MS)
# Tenant index (0 = heaviest) of each location while a profile is active, parallel to _LOCATIONS.
_LOCATION_TENANT = []
_OID_TAGS = [f"urn:oid:1.2.3.4.5.6.7.{i}" for i in range(1, 9)]


def active_profile():
    """The Profile in effect, or None for the built-in distributions."""
    return _active


def apply_profile(data: dict, prefix: str, end_date=None):
    """Switch the shared pools to the profile `data` (parsed by ipa_profile.load_profile).
    Tenants become <prefix>0001..<prefix>NNNN, heaviest first; locations, the timeline and
    every sampler follow the profile. Returns the Profile."""
    global _active, _TS_MIN_MS, _TS_MAX_MS
    set_tenant_prefix(prefix)          # validates the prefix
    profile = ipa_profile.Profile(data, end_date)
    _TENANTS[:] = [f"{prefix}{i:04d}" for i in range(1, profile.tenant_count + 1)]
    _TENANT_IDX.clear()
    _TENANT_IDX.update({t: i for i, t in enumerate(_TENANTS)})
    _LOCATIONS[:] = [_derived_uuid(_NS_LOCATION, i) for i in range(profile.location_total)]
    _LOCATION_TENANT[:] = [i for i, n in enumerate(profile.location_counts) for _ in range(n)]
    _TS_MIN_MS, _TS_MAX_MS = profile.window_start_ms, profile.window_end_ms
    _active = profile
    _null_column_cache.clear()
    return profile


def clear_profile(prefix: str = "tenant_") -> None:
    """Back to the built-in 50 tenants (named with `prefix`), their locations and timeline."""
    global _active, _TS_MIN_MS, _TS_MAX_MS
    _active = None
    _null_column_cache.clear()
    set_tenant_prefix(prefix)
    _LOCATIONS[:] = _LEGACY_LOCATIONS
    _LOCATION_TENANT.clear()
    _TS_MIN_MS, _TS_MAX_MS = _LEGACY_TS


def _resolve_label(label):
    """A profile category label as a value. Labels in angle brackets stand for a class of
    value that identifies no one in the profile; each becomes a synthetic one."""
    if label == "<null>":
        return None
    if label == "<uuid>":
        return _rand_uuid()
    if label == "<email>":
        return f"{random.choice(_USERS)}@example.com"
    if label == "<service-account>":
        name = f"ipa-{_rand_uuid()[:13].upper().replace('-', '')}"
        return f"{name}@{name}.example.com"
    if label == "<base64>":
        return base64.b64encode(random.choice(_USERS).encode()).decode()
    if label == "<oid>":
        return random.choice(_OID_TAGS)
    if label == "<other>":
        return random.choice(_USERS)
    return label


def _profile_pick(category):
    return _resolve_label(_active.pick(category))


def _pick_source(category):
    """A patient/activity source: the built-in list, or the category's real mix in profile mode."""
    if _active is not None:
        return _profile_pick(category)
    return random.choice(_PATIENT_SOURCES)


def _profile_identifier():
    tag_class = _active.identifier_parts["identifier_tag"].pick()
    value_class = _active.identifier_parts["identifier_value"].pick()
    tag = {"oid": lambda: random.choice(_OID_TAGS), "uuid": _rand_uuid}.get(
        tag_class, lambda: random.choice(_IDENTIFIER_TAGS))()
    if value_class == "uuid":
        value = _rand_uuid()
    elif value_class == "letter-digits":
        value = random.choice("AEZ") + str(random.randint(10_000, 99_999_999))
    elif value_class == "digits":
        value = str(random.randint(100_000, 99_999_999))
    else:
        value = _rand_uuid()[:8]
    return tag, value


def _profile_identifiers(n):
    if n is None:
        n = {"one": 1, "many": random.randint(2, 3)}.get(_active.pick_shape("identifiers_count"), 0)
    return [_profile_identifier() for _ in range(n)]
