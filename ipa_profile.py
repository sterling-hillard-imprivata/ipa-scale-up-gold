"""Profile mode: load an aggregate-only profile of the real data (written by profile_snowflake.py)
and turn it into the samplers generator_common.py and table_generators.py draw from.

Nothing here touches global state: a Profile is built from the parsed JSON and handed to
generator_common.apply_profile(). A profile that is missing, not JSON, or lacks a key the
generator reads is an error that names the key; there is no fallback to the built-in
distributions.

Modelled: tenant concentration (one shared tenant space, heaviest tenant first), the activity
timeline by month, empty-workflow and null-location rates per source table, event mixes,
category vocabularies (sources, sex, race, update types, import results, ID-proofing templates),
identifier and match shapes, deletion delay, and the locations reference table.

Not modelled: single patients with hundreds of thousands of events, the 28k-tenant spread of face
biometric data (face rows use the same tenants as everything else), per-tenant retention settings,
and real created_by / read_by user populations. Locations per tenant are capped at LOCATION_CAP
(the real maximum is over 100k for one tenant).
"""

import bisect
import datetime
import json
import random

PROFILE_VERSION = 1
LOCATION_CAP = 2000

# Irrational steps for the low-discrepancy sequences that map an entity index to a tenant, a
# month and a position inside the month. Different steps keep the three independent.
_STEP_TENANT = 0.6180339887498949
_STEP_MONTH = 0.7548776662466927
_STEP_WITHIN = 0.5698402909980532

_DAY_MS = 86_400_000

_DELETION_DELAY_PS = (0.10, 0.25, 0.50, 0.75, 0.90, 0.99)
_LOCATION_QUANTILE_PS = (0.5, 0.9, 0.99, 1.0)

# Source tables whose empty-workflow rate / null-location rate the generator reads.
_EMPTY_WORKFLOW_TABLES = (
    "patient_audit_creations", "patient_audit_deletions", "patient_audit_reads",
    "patient_audit_searches", "patient_audit_updates", "activity_pre_enroll_identifications",
    "activity_identifications", "activity_verifications", "activity_demographic_identifications",
    "activity_emergency_searches", "face_biometric_enrollments", "face_biometric_identifications",
    "face_biometric_verifications", "face_biometric_deletions",
)
# Source tables whose message metadata (version, event name, service name, actor) and nullable
# columns the generator reads. Kept in step with _METADATA_TABLES in profile_snowflake.py.
METADATA_TABLES = (
    "patient_audit_creations", "patient_audit_deletions", "patient_audit_reads", "patient_audit_searches",
    "patient_audit_updates", "patient_audit_consent_saves", "activity_identifications",
    "activity_verifications", "activity_pre_enroll_identifications", "activity_demographic_identifications",
    "activity_emergency_searches", "activity_pre_demographics_update_verifications",
    "face_biometric_enrollments", "face_biometric_identifications", "face_biometric_verifications",
    "face_biometric_deletions", "face_biometric_paravision_face_analyze_results", "configuration_audit",
    "data_import_processing_result", "hl7_outbound_photo_uploads",
)
_NULL_LOCATION_TABLES = (
    "patient_audit_creations", "patient_audit_deletions", "patient_audit_reads",
    "patient_audit_searches", "patient_audit_updates", "activity_pre_enroll_identifications",
    "activity_identifications", "activity_verifications", "activity_demographic_identifications",
    "activity_emergency_searches",
)
_CATEGORIES = (
    "patient_creation_source", "patient_creation_sex", "patient_creation_race",
    "patient_creation_assurance", "patient_deletion_deleted_by", "identification_source",
    "verification_source", "pre_enroll_source", "patient_update_type",
    "patient_update_is_encrypted", "face_enrollment_source", "data_import_result",
    "idv_template_type", "idv_status", "idv_vendor_environment", "face_analysis_metadata",
)
_SHAPES = (
    "identifiers_count", "identifier_value", "identifier_tag", "identification_matches_count",
    "emergency_matches_count", "search_patient_ids_count", "pre_enroll_has_match",
    "verification_has_match", "demographic_types",
)
_TENANT_SHARE_SOURCES = ("patient_audit", "patient_audit_reads", "activity")


class ProfileError(ValueError):
    """The profile file is missing, unreadable, or lacks something the generator needs."""


def _get(data, dotted, path):
    node = data
    for part in dotted.split("."):
        if not isinstance(node, dict) or part not in node:
            raise ProfileError(f"profile {path} is missing '{dotted}'; regenerate it with profile_snowflake.py")
        node = node[part]
    return node


def load_profile(path):
    """Parse and validate the profile at `path`; returns the parsed dict."""
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        raise ProfileError(f"profile file not found: {path}") from None
    except (OSError, json.JSONDecodeError) as e:
        raise ProfileError(f"cannot read profile {path}: {e}") from e
    if not isinstance(data, dict):
        raise ProfileError(f"profile {path} must be a JSON object")
    version = _get(data, "profile_version", path)
    if version != PROFILE_VERSION:
        raise ProfileError(f"profile {path} has version {version}, this generator reads version {PROFILE_VERSION}")

    required = [
        "time.occurred_at_min", "time.occurred_at_max", "time.activity_month_share",
        "event_mix.activity_events", "event_mix.patient_audit_events",
        "structure.creation_shares_workflow_with_pre_enroll", "structure.deletion_before_creation",
        "structure.deletion_delay_days_quantiles", "face_biometric.null_authenticator",
        "data_import.null_patient_id", "data_import.jobs", "rows.data_import_processing_result",
        "locations.tenants_with_locations", "locations.archived_share",
        "locations.null_external_id", "locations.per_tenant_quantiles",
    ]
    required += [f"tenant_shares.{s}.{f}" for s in _TENANT_SHARE_SOURCES
                 for f in ("tenants", "top_shares", "tail_share")]
    required += [f"rates.{t}.empty_workflow" for t in _EMPTY_WORKFLOW_TABLES]
    required += [f"rates.{t}.null_location" for t in _NULL_LOCATION_TABLES]
    required += [f"metadata.{t}.{f}" for t in METADATA_TABLES for f in ("combos", "actor_user_id_null")]
    required += [f"null_rates.{t}" for t in METADATA_TABLES]
    required += [f"categories.{c}" for c in _CATEGORIES]
    required += [f"shapes.{s}" for s in _SHAPES]
    for dotted in required:
        _get(data, dotted, path)

    for name in (*(f"categories.{c}" for c in _CATEGORIES), *(f"shapes.{s}" for s in _SHAPES)):
        dist = _get(data, name, path)
        if not isinstance(dist, dict) or not dist or not all(isinstance(v, (int, float)) and v >= 0 for v in dist.values()) \
                or sum(dist.values()) <= 0:
            raise ProfileError(f"profile {path}: '{name}' must be a non-empty {{label: share}} mapping with positive total")
    for t in METADATA_TABLES:
        combos = data["metadata"][t]["combos"]
        if not isinstance(combos, list) or not combos or not all(
                isinstance(c, list) and len(c) == 4 and all(isinstance(x, str) for x in c[:3])
                and isinstance(c[3], (int, float)) and c[3] > 0 for c in combos):
            raise ProfileError(f"profile {path}: 'metadata.{t}.combos' must be a non-empty list of "
                               "[version, event name, service name, share]")
        rates = data["null_rates"][t]
        if not isinstance(rates, dict) or not all(isinstance(v, (int, float)) and 0 <= v <= 1 for v in rates.values()):
            raise ProfileError(f"profile {path}: 'null_rates.{t}' must map column names to rates between 0 and 1")
    for doc in _get(data, "categories.face_analysis_metadata", path):
        try:
            ok = isinstance(json.loads(doc), dict)
        except json.JSONDecodeError:
            ok = False
        if not ok:
            raise ProfileError(f"profile {path}: 'categories.face_analysis_metadata' labels must be JSON objects")
    if len(_get(data, "structure.deletion_delay_days_quantiles", path)) != len(_DELETION_DELAY_PS):
        raise ProfileError(f"profile {path}: 'structure.deletion_delay_days_quantiles' must have "
                           f"{len(_DELETION_DELAY_PS)} values")
    if len(_get(data, "locations.per_tenant_quantiles", path)) != len(_LOCATION_QUANTILE_PS):
        raise ProfileError(f"profile {path}: 'locations.per_tenant_quantiles' must have "
                           f"{len(_LOCATION_QUANTILE_PS)} values")
    return data


class Weighted:
    """Draws labels in proportion to their shares."""

    def __init__(self, shares):
        self.labels = list(shares)
        total = 0.0
        self._cum = []
        for share in shares.values():
            total += share
            self._cum.append(total)

    def pick(self):
        return random.choices(self.labels, cum_weights=self._cum, k=1)[0]


def interpolate(ps, values, u):
    """Value at probability u by linear interpolation between (p, value) knots."""
    i = bisect.bisect_left(ps, u)
    if i == 0:
        return values[0]
    if i >= len(ps):
        return values[-1]
    span = ps[i] - ps[i - 1]
    return values[i - 1] + (values[i] - values[i - 1]) * ((u - ps[i - 1]) / span if span else 0.0)


def _frac(x):
    return x - int(x)


def _to_date(text, what):
    try:
        return datetime.date.fromisoformat(text[:10])
    except ValueError:
        raise ProfileError(f"profile {what} is not an ISO date: {text!r}") from None


def _ms(d):
    return int(datetime.datetime(d.year, d.month, d.day, tzinfo=datetime.timezone.utc).timestamp() * 1000)


def _rank_vector(entry, n):
    """The n largest tenants' shares of one table, padded with the tail share if the profile
    kept fewer than n ranks."""
    shares = list(entry["top_shares"][:n])
    missing = n - len(shares)
    if missing > 0:
        shares += [(entry["tail_share"] / missing) if entry["tail_share"] > 0 else min(shares)] * missing
    return shares


class Profile:
    """Samplers and derived tables for one profile. `end_date` (a date) moves the end of the
    timeline; months after it are dropped and the month that contains it is cut short."""

    def __init__(self, data, end_date=None):
        self.data = data
        self._build_tenants()
        self._build_timeline(end_date)
        self._build_locations()
        self.categories = {c: Weighted(data["categories"][c]) for c in _CATEGORIES}
        self.shapes = {s: Weighted(data["shapes"][s]) for s in _SHAPES}
        self._combo_pickers = {
            t: Weighted({str(i): c[3] for i, c in enumerate(data["metadata"][t]["combos"])})
            for t in METADATA_TABLES}
        self._analysis_documents = {label: json.loads(label) for label in data["categories"]["face_analysis_metadata"]}
        # Identifier tag/value classes for an identifier that exists ('none' means no identifier).
        self.identifier_parts = {}
        for name in ("identifier_tag", "identifier_value"):
            present = {k: v for k, v in data["shapes"][name].items() if k != "none"}
            if not present or sum(present.values()) <= 0:
                raise ProfileError(f"profile 'shapes.{name}' has no class other than 'none'")
            self.identifier_parts[name] = Weighted(present)
        self.demographic_types = {label: json.loads(label) for label in data["shapes"]["demographic_types"]}
        self.deletion_delay_days = list(data["structure"]["deletion_delay_days_quantiles"])
        self.deletion_before_creation = data["structure"]["deletion_before_creation"]
        self.creation_shares_workflow = data["structure"]["creation_shares_workflow_with_pre_enroll"]
        self.null_authenticator = data["face_biometric"]["null_authenticator"]
        self.null_import_patient = data["data_import"]["null_patient_id"]
        self.import_job_size = max(1, round(data["rows"]["data_import_processing_result"] / data["data_import"]["jobs"]))
        self.archived_share = data["locations"]["archived_share"]
        self.null_external_id = data["locations"]["null_external_id"]

    # -- tenants ---------------------------------------------------------------------------------

    def _build_tenants(self):
        ts = self.data["tenant_shares"]
        self.tenant_count = int(ts["patient_audit"]["tenants"])
        if self.tenant_count < 1:
            raise ProfileError("profile has no tenants in tenant_shares.patient_audit")
        vectors = [_rank_vector(ts[s], self.tenant_count) for s in _TENANT_SHARE_SOURCES]
        weights = [sum(v[i] for v in vectors) / len(vectors) for i in range(self.tenant_count)]
        total = sum(weights)
        self.tenant_weights = [w / total for w in weights]
        self._tenant_cum = []
        acc = 0.0
        for w in self.tenant_weights:
            acc += w
            self._tenant_cum.append(acc)
        self._tenant_cum[-1] = 1.0

    def tenant_index(self, k):
        """Tenant (0 = heaviest) of entity k."""
        return bisect.bisect_right(self._tenant_cum, _frac(k * _STEP_TENANT))

    # -- timeline --------------------------------------------------------------------------------

    def _build_timeline(self, end_date):
        t = self.data["time"]
        start = _to_date(t["occurred_at_min"], "time.occurred_at_min")
        end = end_date or _to_date(t["occurred_at_max"], "time.occurred_at_max")
        if end <= start:
            raise ProfileError(f"timeline end {end} is not after its start {start}")
        self.window_start_ms = _ms(start)
        self.window_end_ms = _ms(end) + _DAY_MS - 1      # last millisecond of the end date
        # Leave a week of headroom so events placed after an entity's base time stay inside.
        base_max = self.window_end_ms - 7 * _DAY_MS
        if base_max <= self.window_start_ms:
            raise ProfileError("timeline is shorter than the one-week headroom")
        segments = []
        for month, share in sorted(t["activity_month_share"].items()):
            first = _to_date(month + "-01", f"time.activity_month_share key {month!r}")
            nxt = datetime.date(first.year + first.month // 12, first.month % 12 + 1, 1)
            lo, hi = max(_ms(first), self.window_start_ms), min(_ms(nxt), base_max)
            if hi > lo:
                segments.append((lo, hi, share * (hi - lo) / (_ms(nxt) - _ms(first))))
        if not segments:
            raise ProfileError("no month of time.activity_month_share overlaps the timeline")
        total = sum(w for _, _, w in segments)
        self._segments = segments
        self._month_cum = []
        acc = 0.0
        for _, _, w in segments:
            acc += w / total
            self._month_cum.append(acc)
        self._month_cum[-1] = 1.0

    def base_ts(self, k):
        i = bisect.bisect_right(self._month_cum, _frac(k * _STEP_MONTH))
        lo, hi, _ = self._segments[i]
        return lo + int(_frac(k * _STEP_WITHIN) * (hi - lo))

    def deletion_delay_ms(self):
        days = interpolate((0.0, *_DELETION_DELAY_PS, 1.0),
                           (0.0, *self.deletion_delay_days, self.deletion_delay_days[-1] * 1.1), random.random())
        return int(days * _DAY_MS)

    # -- locations -------------------------------------------------------------------------------

    def _build_locations(self):
        loc = self.data["locations"]
        owners = min(int(loc["tenants_with_locations"]), self.tenant_count)
        self.location_tenants = owners
        q = loc["per_tenant_quantiles"]
        ps, vals = (0.0, *_LOCATION_QUANTILE_PS), (1.0, *q)
        # Largest counts go to the heaviest tenants.
        self.location_counts = [
            min(LOCATION_CAP, max(1, round(interpolate(ps, vals, 1 - (i + 0.5) / owners)))) for i in range(owners)]
        self.location_starts = []
        acc = 0
        for n in self.location_counts:
            self.location_starts.append(acc)
            acc += n
        self.location_total = acc
        self.location_owner_mass = sum(self.tenant_weights[:owners])

    def location_range(self, tenant_idx):
        """(first index, count) of the tenant's locations, or None if it owns none."""
        if tenant_idx >= self.location_tenants:
            return None
        return self.location_starts[tenant_idx], self.location_counts[tenant_idx]

    def location_probability(self, table):
        """Chance that an event of `table` carries a location, given its tenant owns some.
        Scaled up by the share of events that come from tenants without locations."""
        null_rate = self.data["rates"][table]["null_location"]
        return min(1.0, (1.0 - null_rate) / self.location_owner_mass)

    def empty_workflow_rate(self, table):
        return self.data["rates"][table]["empty_workflow"]

    # -- message metadata, nullable columns, face analysis documents -----------------------------

    def message_metadata(self, table):
        """(version, event name, service name, actor is empty) for one event of source `table`."""
        entry = self.data["metadata"][table]
        version, event_name, service, _ = entry["combos"][int(self._combo_pickers[table].pick())]
        return version, event_name, service, random.random() < entry["actor_user_id_null"]

    def null_rates(self, table):
        """{column (lower case, as in the source table): share of rows where it is empty}."""
        return self.data["null_rates"][table]

    def analysis_metadata(self):
        """The model-configuration document of one face analysis result, as {key: value}."""
        return self._analysis_documents[self.categories["face_analysis_metadata"].pick()]

    # -- vocabularies ----------------------------------------------------------------------------

    def pick(self, category):
        return self.categories[category].pick()

    def pick_shape(self, shape):
        return self.shapes[shape].pick()

    def pick_count(self, shape):
        """An integer count from a shape whose labels are counts ('10' stands for 10 or more)."""
        n = int(self.shapes[shape].pick())
        return n if n < 10 else random.randint(10, 12)

    def share(self, shape, label):
        dist = self.data["shapes"][shape]
        return dist.get(label, 0.0) / sum(dist.values())

    def mix_for(self, table, legacy_weights):
        """Event-type weights summing to 1: types in the profile take their profile share of
        what the profile covers; types it lacks keep their share of the built-in weights."""
        profile_mix = self.data["event_mix"][table]
        unknown = set(profile_mix) - set(legacy_weights)
        if unknown:
            raise ProfileError(f"event_mix.{table} names event types the generator does not know: {sorted(unknown)}")
        legacy_total = sum(legacy_weights.values())
        absent = {t: w / legacy_total for t, w in legacy_weights.items() if t not in profile_mix}
        covered = 1.0 - sum(absent.values())
        total = sum(profile_mix.values())
        return {**{t: covered * v / total for t, v in profile_mix.items()}, **absent}
