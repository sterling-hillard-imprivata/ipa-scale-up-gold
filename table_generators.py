"""One generator per table: column groups, event-type mixes and the row builders, plus the
TABLES registry that generate_data.py iterates over. Each generator returns
(event_type, columns, "(v1, v2, ...)") for one row. The module docstring of generate_data.py
explains the migration numbers that comments refer to."""

import datetime
import itertools
import random

import ipa_profile
from generator_common import (
    _LOCATION_TENANT, _NS_IMPORT_JOB, _pick_source, _profile_identifier, _profile_pick,
    active_profile, apply_profile as _apply_profile_state,
    clear_profile as _clear_profile_state,
    DAY_MS, MONTH_MS, _ASSURANCE_LEVELS, _CONFIG_ACTIONS, _CONFIG_NAMES, _DEMOGRAPHIC_TYPES,
    _DEVICE_NAMES, _FIRST_NAMES, _IDENTIFIER_TAGS, _IMPORT_RESULTS, _LAST_NAMES, _LOCATIONS,
    _LOCATIONS_PER_TENANT, _METADATA_COLS, _NS_INQUIRY, _PATIENTS,
    _RETENTION_MONTHS, _SETTINGS_NAME, _SEXES, _TENANTS, _TS_MIN_MS, _UPDATE_DEMOGRAPHIC_TYPES,
    _UPDATE_DEMOGRAPHIC_WEIGHTS, _USERS, _WORKFLOWS, _arr_act_matches, _arr_bio_matches,
    _arr_id_tuples, _arr_s, _authenticator_of, _catalog_of, _deletion_ts, _derived_uuid,
    _location_of, _map_ss, _match_score, _maybe_empty_workflow, _metadata_vals, _ms_to_iso, _near,
    _patient_of, _pick_entity, _rand_date, _rand_identifiers, _rand_uuid, _tenant_of, _user_of,
    _workflow_of, ch_str, finish_row, rand_ts, rand_ts_after, source_table, sql_bool, sql_float, sql_int,
    sql_str,
)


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


def _analysis_document():
    """The analysis result's model-configuration map: empty as built in, a real document in profile mode."""
    profile = active_profile()
    return {} if profile is None else profile.analysis_metadata()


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
        sql_float(quality), sql_float(threshold), _map_ss(_analysis_document()),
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

class _EventMix:
    """How often each event type of a table occurs: a {event type: weight} mapping."""

    def __init__(self, weights):
        self.initial = dict(weights)
        self.reset(weights)

    def reset(self, weights):
        """Replace the weights in place (profile mode swaps them and back)."""
        self.types = list(weights)
        self.weights = list(weights.values())
        # Cumulative weights let random.choices() skip re-summing on every call.
        self._cum_weights = list(itertools.accumulate(self.weights))

    def pick(self):
        return random.choices(self.types, cum_weights=self._cum_weights, k=1)[0]


_PAT_AUDIT_MIX = _EventMix({
    "PatientCreation": 18.0,
    "PatientSearch": 13.1,
    "PatientRead": 36.7,
    "PatientDeletion": 26.0,
    "ConsentSaved": 0.5,
    "PatientUpdate": 5.8,
})

_ACTIVITY_MIX = _EventMix({
    "PreEnrollIdentification": 54.0,
    "Verification": 11.0,
    "Identification": 15.0,
    "DemographicIdentification": 2.3,
    "PreDemographicsUpdateVerification": 0.04,
    "EmergencySearch": 0.8,
    "WorkflowStarted": 16.9,
})

_FACE_BIO_MIX = _EventMix({
    "Enrollment": 18.2,
    "Identification": 11.7,
    "Verification": 7.8,
    "Deletion": 19.0,
    "AnalysisResult": 43.2,
})

_PHOTO_MIX = _EventMix({
    "PhotoAdded": 95.0,
    "PhotoUpdated": 5.0,
})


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
    return _metadata_vals(tenant, event_type, event_type, _PAT_AUDIT_SERVICE, ts, workflow_id,
                          source_table("patient_audit_events", event_type))


def _unshared_workflow(table):
    """Workflow id for an audit or face event that shares none with another event: None (a fresh
    random id) normally; in profile mode empty at the table's real rate."""
    if active_profile() is None:
        return None
    return _maybe_empty_workflow(_rand_uuid(), table)


def _count(legacy_max, shape):
    """How many items: uniform 0..legacy_max, or the profile's distribution for `shape`."""
    profile = active_profile()
    if profile is None:
        return random.randint(0, legacy_max)
    return profile.pick_count(shape)


def _chance(legacy, shape):
    """True with the built-in probability, or the profile's share of 'yes' for `shape`."""
    profile = active_profile()
    return random.random() < (legacy if profile is None else profile.share(shape, "yes"))


def _pick_race():
    if active_profile() is None:
        return random.choice(["White", "Black", "Asian", "Other", None])
    return _profile_pick("patient_creation_race")


def _pick_sex():
    if active_profile() is None:
        return random.choice(_SEXES)
    return _profile_pick("patient_creation_sex")


def _pick_assurance():
    if active_profile() is None:
        return random.choice(_ASSURANCE_LEVELS)
    return _profile_pick("patient_creation_assurance")


def _pick_deleted_by():
    if active_profile() is None:
        return "Data retention policy" if random.random() < 0.10 else random.choice(_USERS)
    return _profile_pick("patient_deletion_deleted_by")


def _pick_update_type():
    if active_profile() is None:
        return random.choices(_UPDATE_DEMOGRAPHIC_TYPES, weights=_UPDATE_DEMOGRAPHIC_WEIGHTS, k=1)[0]
    return _profile_pick("patient_update_type")


def _pick_is_encrypted():
    if active_profile() is None:
        return random.random() > 0.5
    return active_profile().pick("patient_update_is_encrypted") == "True"


def _creation_workflow(k):
    """Workflow of a PatientCreation: usually the one its PreEnrollIdentification shares."""
    profile = active_profile()
    if profile is None:
        return _maybe_empty_workflow(_workflow_of(k))
    workflow = _workflow_of(k) if random.random() < profile.creation_shares_workflow else _rand_uuid()
    return _maybe_empty_workflow(workflow, "patient_audit_creations")


# One builder per event type. Each takes the entity index k and returns the event's values in
# the order of its _PAT_AUDIT_*_COLS tuple.

def _patient_creation_vals(k):
    tenant = _tenant_of(k)
    # Shares (tenant, workflow) with the PreEnrollIdentification of the same k.
    ts = _near(k)
    metadata = _audit_metadata("PatientCreation", tenant, ts, _creation_workflow(k))
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(_pick_race()),
        sql_str(_rand_date()),
        sql_str(_pick_sex()),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_rand_uuid()),
        sql_str(_pick_assurance()),
        sql_str(_pick_source("patient_creation_source")),
        sql_str(_location_of(tenant, "patient_audit_creations")),
    ]


def _patient_search_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _audit_metadata("PatientSearch", tenant, ts, _unshared_workflow("patient_audit_searches"))
    searched_ids = [random.choice(_PATIENTS) for _ in range(_count(5, "search_patient_ids_count"))]
    return metadata + [
        _arr_s(searched_ids),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_location_of(tenant, "patient_audit_searches")),
    ]


def _patient_read_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _audit_metadata("PatientRead", tenant, ts, _unshared_workflow("patient_audit_reads"))
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_location_of(tenant, "patient_audit_reads")),
    ]


def _patient_deletion_vals(k):
    tenant = _tenant_of(k)
    # Same (tenant, patient) as the creation of k, so audit_extract can restore the
    # original enrollment source; usually after it, occasionally before.
    ts = _deletion_ts(k)
    metadata = _audit_metadata("PatientDeletion", tenant, ts, _unshared_workflow("patient_audit_deletions"))
    deleted_by = _pick_deleted_by()
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(deleted_by),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        _arr_id_tuples(_rand_identifiers()),
        sql_str(_location_of(tenant, "patient_audit_deletions")),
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
        sql_str(_location_of(tenant, "patient_audit_creations")),
    ]


def _patient_update_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    demographic_type = _pick_update_type()
    # A ReEnrollment update shares (tenant, workflow) with the face Enrollment of k (arm 7).
    # Any other update gets a fresh random workflow.
    workflow_id = _workflow_of(k) if demographic_type == "ReEnrollment" else _unshared_workflow("patient_audit_updates")
    metadata = _audit_metadata("PatientUpdate", tenant, ts, workflow_id)
    return metadata + [
        sql_str(_patient_of(k)),
        sql_str(demographic_type),
        sql_str(_rand_uuid()[:12]),   # oldValue
        sql_str(_rand_uuid()[:12]),   # newValue
        sql_bool(_pick_is_encrypted()),
        _arr_id_tuples(_rand_identifiers()),
        sql_int(rand_ts_after(ts)),
        sql_str(random.choice(_USERS)),
        sql_str(_location_of(tenant, "patient_audit_updates")),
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
    event_type = _PAT_AUDIT_MIX.pick()
    k = _pick_entity()
    vals = _PAT_AUDIT_BUILDERS[event_type](k)
    return finish_row("patient_audit_events", event_type, _PAT_AUDIT_COL_MAP[event_type], vals)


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
    return _metadata_vals(tenant, event_type, event_type, _ACTIVITY_SERVICE, ts, workflow_id,
                          source_table("activity_events", event_type))


def _random_or_empty_workflow(table):
    """A fresh workflow id, or '' for the few events the source leaves without one."""
    return _maybe_empty_workflow(_rand_uuid(), table)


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
    if active_profile() is not None:
        return _profile_identifier()
    return random.choice(_IDENTIFIER_TAGS), _rand_uuid()[:8]


def _act_matches(k, shape, n_max=3):
    """Matches for entity k: the patient of k first (so identification activity attaches to a
    patient of this tenant), then random others. `shape` names the profile's distribution of
    the match count."""
    n = _count(n_max, shape)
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
                                  _maybe_empty_workflow(_workflow_of(k), "activity_pre_enroll_identifications"))
    id_tag, id_value = _rand_identifier_pair()
    has_match = _chance(0.25, "pre_enroll_has_match")
    return metadata + [
        sql_str(_rand_date()),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_pick_source("pre_enroll_source")),
        sql_str(_location_of(tenant, "activity_pre_enroll_identifications")),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(has_match)


def _identification_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("Identification", tenant, ts, _random_or_empty_workflow("activity_identifications"))
    matches = _act_matches(k, "identification_matches_count")
    return metadata + [
        _arr_act_matches(matches),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_str(_rand_date()),
        sql_int(rand_ts_after(ts)),
        sql_str(_pick_source("identification_source")),
        sql_str(_location_of(tenant, "activity_identifications")),
    ]


def _verification_vals(k):
    tenant = _tenant_of(k)
    patient = _patient_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("Verification", tenant, ts, _random_or_empty_workflow("activity_verifications"))
    id_tag, id_value = _rand_identifier_pair()
    matched = _chance(0.85, "verification_has_match")
    return metadata + [
        sql_str(patient),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_pick_source("verification_source")),
        sql_str(_location_of(tenant, "activity_verifications")),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(matched, patient)


def _pick_demographic_types():
    profile = active_profile()
    if profile is None:
        return random.sample(_DEMOGRAPHIC_TYPES, random.randint(1, 3))
    return list(profile.demographic_types[profile.pick_shape("demographic_types")])


def _demographic_identification_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("DemographicIdentification", tenant, ts,
                                  _random_or_empty_workflow("activity_demographic_identifications"))
    demographic_types = _pick_demographic_types()
    matched = random.random() < 0.8
    return metadata + [
        _arr_s(demographic_types),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_pick_source("identification_source")),
        sql_str(_location_of(tenant, "activity_demographic_identifications")),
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
        sql_str(_pick_source("identification_source")),
        sql_str(id_tag),
        sql_str(id_value),
    ] + _match_vals(True, patient)


def _emergency_search_vals(k):
    tenant = _tenant_of(k)
    ts = _near(k, MONTH_MS)
    metadata = _activity_metadata("EmergencySearch", tenant, ts,
                                  _random_or_empty_workflow("activity_emergency_searches"))
    matches = _act_matches(k, "emergency_matches_count")
    return metadata + [
        _arr_act_matches(matches),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_pick_source("identification_source")),
        sql_str(_location_of(tenant, "activity_emergency_searches")),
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
    event_type = _ACTIVITY_MIX.pick()
    k = _pick_entity()
    vals = _ACT_BUILDERS[event_type](k)
    return finish_row("activity_events", event_type, _ACT_COL_MAP[event_type], vals)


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
                              "data-import-service", ts, table=source_table("data_import_events", "DataImportProcessingResult"))
    profile = active_profile()
    if profile is None:
        result = random.choice(_IMPORT_RESULTS)
        detail = "Duplicate patient record detected" if result == "DUPLICATE" else ""
        patient, job = _patient_of(k), None    # the job id is drawn in its column position below
    else:
        result = profile.pick("data_import_result")
        detail = f'{{"DUPLICATES_FOUND":"{_rand_uuid()}"}}' if result == "duplicate-found" else None
        patient = None if random.random() < profile.null_import_patient else _patient_of(k)
        # A job is one tenant's run of imports; entities in the same block of k share one.
        job = _derived_uuid(_NS_IMPORT_JOB, (k // profile.import_job_size) * 4096 + profile.tenant_index(k))
    vals = metadata + [
        sql_str(_rand_uuid()),                                      # fhirResourceId
        sql_str(patient),
        _arr_id_tuples(_rand_identifiers(random.randint(1, 4))),
        sql_str(result),
        sql_str(detail),
        sql_str(_rand_uuid() if job is None else job),              # import_job_id
        sql_int(rand_ts_after(ts)),
    ]
    return finish_row("data_import_events", "DataImportProcessingResult", _DATA_IMPORT_COLS, vals)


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
    "identification_deviceInfo_frameRate", "identification_deviceInfo_height",
    "identification_deviceInfo_width",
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
    "analysisResult_deviceInfo_frameRate", "analysisResult_deviceInfo_height",
    "analysisResult_deviceInfo_width",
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
    return _metadata_vals(tenant, event_type, event_type, _FACE_BIO_SERVICE, ts, workflow_id,
                          source_table("face_biometric_events", event_type))


# One builder per event type. Each takes the entity index k and returns the event's values in
# the order of its _FB_*_COLS tuple.

def _enrollment_source():
    if active_profile() is None:
        return "patient" if random.random() < 0.85 else "registrar"
    return _profile_pick("face_enrollment_source")


def _enrollment_vals(k):
    # (tenant, user, authenticator, catalog) is what 00050 matches deletions on; the
    # workflow is shared with a ReEnrollment PatientUpdate of the same k (arm 7).
    ts = _near(k)
    metadata = _face_bio_metadata("Enrollment", _tenant_of(k), ts,
                                  _maybe_empty_workflow(_workflow_of(k), "face_biometric_enrollments"))
    authenticator, catalog = _authenticator_of(k), _catalog_of(k, random.randint(0, 1))
    profile = active_profile()
    if profile is not None and random.random() < profile.null_authenticator:
        authenticator = catalog = None      # enrollments the source recorded without either
    return metadata + [
        sql_str(_user_of(k)),
        sql_str(authenticator),
        sql_str(catalog),
        sql_str(random.choice(_USERS)),
        sql_str(_ms_to_iso(ts)),
        sql_int(rand_ts_after(ts)),
        sql_str(_rand_uuid()),
        # ActiveTenants (00045) needs source = 'patient'; a minority use another source
        # so the Registrar mapping of ReEnrollment (arm 7) is exercised too.
        sql_str(_enrollment_source()),
    ] + _capture_vals()


def _face_identification_vals(k):
    ts = _near(k, MONTH_MS)
    metadata = _face_bio_metadata("Identification", _tenant_of(k), ts, _unshared_workflow("face_biometric_identifications"))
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
    metadata = _face_bio_metadata("Verification", _tenant_of(k), ts, _unshared_workflow("face_biometric_verifications"))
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
    metadata = _face_bio_metadata("Deletion", _tenant_of(k), ts, _unshared_workflow("face_biometric_deletions"))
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
    event_type = _FACE_BIO_MIX.pick()
    k = _pick_entity()
    vals = _FB_BUILDERS[event_type](k)
    return finish_row("face_biometric_events", event_type, _FB_COL_MAP[event_type], vals)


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
                              "configuration-audit-service", ts,
                              table=source_table("configuration_audit_events", "ConfigurationSnapshot"))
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
    return finish_row("configuration_audit_events", "ConfigurationSnapshot", _CONFIG_AUDIT_COLS, vals)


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
    event_type = _PHOTO_MIX.pick()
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
    metadata = _metadata_vals(_tenant_of(k), "PhotoUpload", "PhotoUpload", "hl7-outbound-service", ts,
                              table=source_table("hl7_outbound_events", "PhotoUpload"))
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
    return finish_row("hl7_outbound_events", "PhotoUpload", _HL7_COLS, vals)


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


def _profile_location_row(i):
    """Location i of the profile's pool: mostly archived, created inside the timeline."""
    profile = active_profile()
    owner = _LOCATION_TENANT[i]
    span_days = (profile.window_end_ms - profile.window_start_ms) // DAY_MS - 1
    created = _ms_to_iso(profile.window_start_ms + (i * 7919 % span_days) * DAY_MS)
    created = created.replace("T", " ").replace("Z", ".000000000")
    modified = i % 5 == 0
    vals = [
        sql_str(_TENANTS[owner]),
        sql_str(_LOCATIONS[i]),
        "NULL" if random.random() < profile.null_external_id else sql_str(f"ext-{i:06d}"),
        sql_str(f"{random.choice(_LOCATION_NAMES)} {i - profile.location_starts[owner] + 1}"),
        sql_str(f'{{"timezone": "America/New_York", "floor": {i % 9}}}'),
        sql_bool(random.random() < profile.archived_share),
        sql_str("ipa-import"),
        sql_str(created),
        sql_str("ipa-import") if modified else "NULL",
        sql_str(created) if modified else "NULL",
    ]
    return "Location", _LOCATION_COLS, "(" + ", ".join(vals) + ")"


def _gen_location_row():
    """Emits each (tenant, id) once, in order; the event generators draw location_id from the
    same per-tenant slice, so every event location resolves. Fixed at len(_LOCATIONS) rows."""
    global _location_seq
    i = _location_seq % len(_LOCATIONS)
    _location_seq += 1
    if active_profile() is not None:
        return _profile_location_row(i)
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
    profile = active_profile()
    if profile is None:
        template = random.choices(_IDV_TEMPLATES, _IDV_TEMPLATE_WEIGHTS)[0]
        env = "sandbox" if random.random() < _IDV_SANDBOX_RATE else "prod"
        state = random.choices(_IDV_FINAL_STATES, _IDV_FINAL_WEIGHTS)[0]
    else:
        template = profile.pick("idv_template_type")
        env = profile.pick("idv_vendor_environment")
        state = profile.pick("idv_status")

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
# Profile mode
# ---------------------------------------------------------------------------

def apply_profile(path, prefix, end_date=None):
    """Shape every table's generator after the profile file at `path` (see ipa_profile.py).
    Raises ipa_profile.ProfileError, with the built-in distributions restored, if the profile
    is unusable. Returns the Profile."""
    try:
        data = ipa_profile.load_profile(path)
        profile = _apply_profile_state(data, prefix, end_date)
        _ACTIVITY_MIX.reset(profile.mix_for("activity_events", _ACTIVITY_MIX.initial))
        _PAT_AUDIT_MIX.reset(profile.mix_for("patient_audit_events", _PAT_AUDIT_MIX.initial))
    except ipa_profile.ProfileError:
        clear_profile(prefix)
        raise
    FIXED_ROWS["locations"] = len(_LOCATIONS)
    return profile


def clear_profile(prefix="tenant_"):
    """Restore the built-in tenants, locations, timeline and event mixes."""
    _clear_profile_state(prefix)
    _ACTIVITY_MIX.reset(_ACTIVITY_MIX.initial)
    _PAT_AUDIT_MIX.reset(_PAT_AUDIT_MIX.initial)
    FIXED_ROWS["locations"] = len(_LOCATIONS)
