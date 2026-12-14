#!/usr/bin/env python3
"""
Profile the Snowflake integration-environment extracts into an aggregate-only JSON file that
generate_data.py can use to shape synthetic data (see --profile there).

The extracts hold real patient and user data, so the profile keeps only aggregates: counts,
rates, quantiles, rank-ordered tenant shares and category labels that are product vocabulary.
No tenant, patient, user, workflow or location id and no email, name or free text is written;
free-text columns (created_by and the like) are reduced to a class (null / uuid / email /
service account / base64 / other) unless the value is in _KEEP_LABELS. Check the output before
committing it.

Usage:
    python profile_snowflake.py --tables-dir ../snowflake_tables_int --output snowflake_profile.json

Needs the `duckdb` command-line binary on PATH. Each query is a separate duckdb process, so
memory stays bounded by --memory-limit; the 1.5 GB face_biometric_enrollments.csv is scanned
a handful of times, the whole run takes several minutes.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys

PROFILE_VERSION = 1

# Values of free-text columns that are product vocabulary, not people. Anything else becomes a class.
_KEEP_LABELS = (
    "Unknown", "Data retention policy", "Account access", "Account creation", "Remote enrollment",
    "Data import", "Kiosk", "kiosk", "registrar", "Registrar", "ID proofing", "Automation",
    "Hl7 outbound service", "patient", "clinician",
)

# Source table of each generated event variant whose message metadata (version, event name, service
# name, actor) and nullable columns the generator reproduces.
_METADATA_TABLES = (
    "patient_audit_creations", "patient_audit_deletions", "patient_audit_reads", "patient_audit_searches",
    "patient_audit_updates", "patient_audit_consent_saves", "activity_identifications",
    "activity_verifications", "activity_pre_enroll_identifications", "activity_demographic_identifications",
    "activity_emergency_searches", "activity_pre_demographics_update_verifications",
    "face_biometric_enrollments", "face_biometric_identifications", "face_biometric_verifications",
    "face_biometric_deletions", "face_biometric_paravision_face_analyze_results", "configuration_audit",
    "data_import_processing_result", "hl7_outbound_photo_uploads",
)

# Columns that are never keys the views join on and that the real data leaves empty some of the
# time; a table's rate is recorded for each of these it has. Columns whose empty share is already
# part of a category vocabulary (DELETED_BY is, as '<null>') are left out, or the rate would apply twice.
_NULLABLE_COLUMNS = (
    "CREATED_BY", "CREATED_AT", "READ_BY", "READ_AT", "SEARCHED_BY", "SEARCHED_AT", "DELETED_AT",
    "UPDATED_BY", "UPDATED_AT", "OLD_VALUE", "NEW_VALUE", "CONSENT_ID",
)

# Service names are product vocabulary; anything that is not a plain lower-case token is dropped.
_SERVICE_NAME = "'^[a-z][a-z0-9_-]{2,40}$'"

_UUID = "'^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'"


def _label_sql(col):
    """SQL expression: the value when it is a known label, else a class that identifies no one."""
    keep = ", ".join("'" + v.replace("'", "''") + "'" for v in _KEEP_LABELS)
    return (
        f"CASE WHEN {col} IS NULL OR {col} = '' THEN '<null>' "
        f"WHEN {col} IN ({keep}) THEN {col} "
        f"WHEN regexp_matches({col}, {_UUID}) THEN '<uuid>' "
        f"WHEN {col} LIKE '%@%' THEN "
        f"CASE WHEN {col} LIKE 'ipa-%' THEN '<service-account>' ELSE '<email>' END "
        f"WHEN regexp_matches({col}, '^[A-Za-z0-9+/]{{4,}}={{0,2}}$') AND length({col}) > 8 THEN '<base64>' "
        f"ELSE '<other>' END"
    )


class Duck:
    def __init__(self, tables_dir, memory_limit, threads):
        self.dir = tables_dir
        self.prelude = f"SET memory_limit='{memory_limit}'; SET threads={threads};"
        if not shutil.which("duckdb"):
            sys.exit("ERROR: the duckdb command-line binary is not on PATH")

    def csv(self, name, extra=""):
        path = os.path.join(self.dir, name + ".csv")
        if not os.path.exists(path):
            sys.exit(f"ERROR: {path} not found")
        return f"read_csv('{path}', all_varchar=true, max_line_size=10000000{extra})"

    def q(self, sql):
        """Rows of one query as a list of dicts. A duckdb failure stops the run."""
        proc = subprocess.run(["duckdb", "-json", "-c", self.prelude + " " + sql],
                              capture_output=True, text=True)
        if proc.returncode != 0:
            sys.exit(f"ERROR: duckdb failed ({proc.returncode}) on:\n{sql}\n{proc.stderr}")
        return json.loads(proc.stdout) if proc.stdout.strip() else []

    def one(self, sql):
        rows = self.q(sql)
        return rows[0] if rows else {}

    def dist(self, expr, name, where="", limit=40):
        """{value: share} of a categorical expression over table `name`, most common first."""
        rows = self.q(
            f"SELECT {expr} v, count(*) n FROM {self.csv(name)} {where} GROUP BY 1 ORDER BY 2 DESC LIMIT {limit}")
        total = self.one(f"SELECT count(*) n FROM {self.csv(name)} {where}")["n"]
        return {str(r["v"]): round(r["n"] / total, 6) for r in rows}


def tenant_shares(d, name, top=2000):
    """Rank-ordered share of rows per tenant (largest first), without the tenant ids."""
    rows = d.q(f"SELECT count(*) n FROM {d.csv(name)} GROUP BY TENANT_ID ORDER BY 1 DESC")
    total = sum(r["n"] for r in rows)
    return {
        "tenants": len(rows),
        "rows": total,
        "top_shares": [round(r["n"] / total, 7) for r in rows[:top]],
        "tail_share": round(sum(r["n"] for r in rows[top:]) / total, 7),
    }


def null_rate(col):
    return f"avg(({col} IS NULL OR {col} = '')::int)"


def message_metadata(d, table):
    """The (version, event name, service name) combinations of `table`, most common first, and how
    often the actor is empty. Only plain lower-case service names are kept."""
    src = d.csv(table)
    rows = d.q(f"SELECT VERSION v, EVENT_NAME e, SERVICE_NAME s, count(*) n FROM {src} "
               f"WHERE regexp_matches(SERVICE_NAME, {_SERVICE_NAME}) GROUP BY ALL ORDER BY n DESC LIMIT 12")
    if not rows:
        sys.exit(f"ERROR: {table} has no row with a plain service name; the metadata profile would be empty")
    total = sum(r["n"] for r in rows)
    return {
        "combos": [[r["v"], r["e"], r["s"], round(r["n"] / total, 6)] for r in rows],
        "actor_user_id_null": round(d.one(f"SELECT {null_rate('ACTOR_USER_ID')} v FROM {src}")["v"], 5),
    }


def nullable_column_rates(d, table):
    """{column (lower case): share of rows where it is empty} for the _NULLABLE_COLUMNS `table` has."""
    present = {r["column_name"] for r in d.q(f"DESCRIBE SELECT * FROM {d.csv(table)}")}
    cols = [c for c in _NULLABLE_COLUMNS if c in present]
    if not cols:
        return {}
    sel = ", ".join(f"{null_rate(c)} AS {c.lower()}" for c in cols)
    return {k: round(v, 5) for k, v in d.one(f"SELECT {sel} FROM {d.csv(table)}").items()}


def analysis_metadata_documents(d, limit=6):
    """{compact JSON: share} of the model-configuration documents on face analysis results.
    The documents hold model names, versions and scoring parameters only; a document with a
    non-string value (the loader's Map(String, String) cannot hold it) or anything that looks
    like an id or an email stops the run rather than reaching the profile."""
    rows = d.q(f"SELECT METADATA m, count(*) n FROM {d.csv('face_biometric_paravision_face_analyze_results')} "
               f"WHERE METADATA IS NOT NULL AND METADATA <> '' GROUP BY 1 ORDER BY 2 DESC LIMIT {limit * 3}")
    kept = {}
    for r in rows:
        doc = json.loads(r["m"])
        if not isinstance(doc, dict) or not all(isinstance(v, str) for v in doc.values()):
            continue
        text = json.dumps(doc, sort_keys=True, separators=(",", ":"))
        if "@" in text or re.search(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-", text):
            sys.exit("ERROR: a face analysis metadata document contains an id or an email; refusing to profile it")
        kept[text] = r["n"]
        if len(kept) == limit:
            break
    if not kept:
        sys.exit("ERROR: no face analysis metadata document with only string values was found")
    total = sum(kept.values())
    return {text: round(n / total, 6) for text, n in kept.items()}


def profile(d):
    out = {"profile_version": PROFILE_VERSION, "source": "snowflake integration extracts"}

    # -- volumes ---------------------------------------------------------------------------------
    tables = ["activity_identifications", "activity_verifications", "activity_pre_enroll_identifications",
              "activity_demographic_identifications", "activity_emergency_searches",
              "patient_audit_creations", "patient_audit_deletions", "patient_audit_reads",
              "patient_audit_searches", "patient_audit_updates", "data_import_processing_result",
              "face_biometric_enrollments", "id_proofing_inquiries", "location", "enrollment_licenses"]
    out["rows"] = {t: d.one(f"SELECT count(*) n FROM {d.csv(t)}")["n"] for t in tables}

    # -- event mixes (row share per event type) --------------------------------------------------
    act = {k: out["rows"][t] for k, t in [
        ("Identification", "activity_identifications"), ("Verification", "activity_verifications"),
        ("PreEnrollIdentification", "activity_pre_enroll_identifications"),
        ("DemographicIdentification", "activity_demographic_identifications"),
        ("EmergencySearch", "activity_emergency_searches")]}
    pa = {k: out["rows"][t] for k, t in [
        ("PatientCreation", "patient_audit_creations"), ("PatientDeletion", "patient_audit_deletions"),
        ("PatientRead", "patient_audit_reads"), ("PatientSearch", "patient_audit_searches"),
        ("PatientUpdate", "patient_audit_updates")]}
    out["event_mix"] = {
        "activity_events": {k: v / sum(act.values()) for k, v in act.items()},
        "patient_audit_events": {k: v / sum(pa.values()) for k, v in pa.items()},
    }
    out["activity_extract_arms"] = d.dist("ACTIVITY_TYPE || ': ' || ACTIVITY_SUBTYPE", "activity_extract")

    # -- tenants: how rows concentrate -----------------------------------------------------------
    out["tenant_shares"] = {
        "patient_audit": tenant_shares(d, "patient_audit_creations"),
        "patient_audit_reads": tenant_shares(d, "patient_audit_reads"),
        "activity": tenant_shares(d, "activity_extract"),
        "face_biometric": tenant_shares(d, "face_biometric_enrollments"),
        "data_import": tenant_shares(d, "data_import_processing_result"),
        "id_proofing": tenant_shares(d, "id_proofing_inquiries"),
    }

    # -- time ------------------------------------------------------------------------------------
    months = d.q(f"SELECT substr(ACTIVITY_DATE,1,7) ym, count(*) n FROM {d.csv('activity_extract')} "
                 "WHERE ACTIVITY_DATE >= '2024-01' GROUP BY 1 ORDER BY 1")
    total = sum(r["n"] for r in months)
    out["time"] = {
        "first_month": months[0]["ym"], "last_month": months[-1]["ym"],
        "activity_month_share": {r["ym"]: round(r["n"] / total, 6) for r in months},
        "occurred_at_min": d.one(f"SELECT min(OCCURRED_AT) v FROM {d.csv('patient_audit_creations')}")["v"],
        "occurred_at_max": d.one(f"SELECT max(OCCURRED_AT) v FROM {d.csv('patient_audit_creations')}")["v"],
    }

    # -- empty workflow / null location / null source per table ----------------------------------
    rates = {}
    for t in tables:
        if t in ("location", "enrollment_licenses", "id_proofing_inquiries"):
            continue
        cols = {"empty_workflow": "WORKFLOW_ID"}
        if t not in ("data_import_processing_result", "face_biometric_enrollments"):
            cols["null_location"] = "LOCATION_ID"
        if t in ("activity_identifications", "activity_verifications", "activity_pre_enroll_identifications",
                 "activity_demographic_identifications", "activity_emergency_searches",
                 "patient_audit_creations", "face_biometric_enrollments"):
            cols["null_source"] = "SOURCE"
        sel = ", ".join(f"{null_rate(c)} AS {k}" for k, c in cols.items())
        rates[t] = {k: round(v, 5) for k, v in d.one(f"SELECT {sel} FROM {d.csv(t)}").items()}
    for t in ("face_biometric_identifications", "face_biometric_verifications", "face_biometric_deletions"):
        rates[t] = {"empty_workflow": round(d.one(
            f"SELECT {null_rate('WORKFLOW_ID')} v FROM {d.csv(t)}")["v"], 5)}
    out["rates"] = rates

    # -- message metadata and nullable columns per source table ----------------------------------
    out["metadata"] = {t: message_metadata(d, t) for t in _METADATA_TABLES}
    out["null_rates"] = {t: nullable_column_rates(d, t) for t in _METADATA_TABLES}

    # -- categorical vocabularies ----------------------------------------------------------------
    out["categories"] = {
        "patient_creation_source": d.dist(_label_sql("SOURCE"), "patient_audit_creations"),
        "patient_creation_sex": d.dist("coalesce(SEX,'<null>')", "patient_audit_creations", limit=10),
        "patient_creation_race": d.dist("coalesce(RACE,'<null>')", "patient_audit_creations", limit=10),
        "patient_creation_assurance": d.dist("coalesce(ASSURANCE_LEVEL,'<null>')", "patient_audit_creations", limit=5),
        "patient_creation_created_by": d.dist(_label_sql("CREATED_BY"), "patient_audit_creations"),
        "patient_deletion_deleted_by": d.dist(_label_sql("DELETED_BY"), "patient_audit_deletions"),
        "patient_read_read_by": d.dist(_label_sql("READ_BY"), "patient_audit_reads"),
        "patient_update_type": d.dist(
            f"CASE WHEN regexp_matches(UPDATED_DEMOGRAPHIC_TYPE, {_UUID}) THEN '<uuid>' "
            "WHEN UPDATED_DEMOGRAPHIC_TYPE LIKE 'urn:oid:%' THEN '<oid>' ELSE UPDATED_DEMOGRAPHIC_TYPE END",
            "patient_audit_updates", limit=20),
        "patient_update_is_encrypted": d.dist("IS_ENCRYPTED", "patient_audit_updates", limit=3),
        "activity_extract_source": d.dist(_label_sql("SOURCE"), "activity_extract"),
        "identification_source": d.dist(_label_sql("SOURCE"), "activity_identifications"),
        "verification_source": d.dist(_label_sql("SOURCE"), "activity_verifications"),
        "pre_enroll_source": d.dist(_label_sql("SOURCE"), "activity_pre_enroll_identifications"),
        "face_enrollment_source": d.dist("coalesce(SOURCE,'<null>')", "face_biometric_enrollments", limit=5),
        "data_import_result": d.dist("RESULT", "data_import_processing_result", limit=10),
        "data_import_detail": d.dist(
            "CASE WHEN DETAIL IS NULL THEN '<null>' WHEN DETAIL LIKE '{\"DUPLICATES_FOUND\"%' THEN 'duplicates-found' "
            "ELSE '<other>' END", "data_import_processing_result", limit=5),
        "idv_template_type": d.dist("TEMPLATE_TYPE", "id_proofing_inquiries", limit=15),
        "idv_status": d.dist("STATUS", "id_proofing_inquiries", limit=5),
        "idv_vendor_environment": d.dist("VENDOR_ENVIRONMENT", "id_proofing_inquiries", limit=5),
        "face_analysis_metadata": analysis_metadata_documents(d),
    }

    # -- shapes ----------------------------------------------------------------------------------
    ident_shape = (
        "CASE WHEN IDENTIFIERS IS NULL THEN 'null' WHEN IDENTIFIERS = '[]' THEN 'empty' "
        "WHEN json_array_length(IDENTIFIERS::JSON) = 1 THEN 'one' ELSE 'many' END")
    ident_value = (
        "CASE WHEN IDENTIFIERS IS NULL OR IDENTIFIERS = '[]' THEN 'none' "
        f"WHEN regexp_matches(json_extract_string(IDENTIFIERS::JSON, '$[0].value'), {_UUID}) THEN 'uuid' "
        "WHEN regexp_matches(json_extract_string(IDENTIFIERS::JSON, '$[0].value'), '^[A-Za-z]{1,2}[0-9]+$') THEN 'letter-digits' "
        "WHEN regexp_matches(json_extract_string(IDENTIFIERS::JSON, '$[0].value'), '^[0-9]+$') THEN 'digits' ELSE 'other' END")
    ident_tag = (
        "CASE WHEN IDENTIFIERS IS NULL OR IDENTIFIERS = '[]' THEN 'none' "
        "WHEN json_extract_string(IDENTIFIERS::JSON, '$[0].tag') LIKE 'urn:oid:%' THEN 'oid' "
        f"WHEN regexp_matches(json_extract_string(IDENTIFIERS::JSON, '$[0].tag'), {_UUID}) THEN 'uuid' ELSE 'other' END")
    out["shapes"] = {
        "identifiers_count": d.dist(ident_shape, "patient_audit_creations", limit=5),
        "identifier_value": d.dist(ident_value, "patient_audit_creations", limit=6),
        "identifier_tag": d.dist(ident_tag, "patient_audit_creations", limit=4),
        "identification_matches_count": d.dist(
            "least(json_array_length(MATCHES::JSON), 10)", "activity_identifications", limit=12),
        "emergency_matches_count": d.dist(
            "least(json_array_length(MATCHES::JSON), 10)", "activity_emergency_searches", limit=12),
        "search_patient_ids_count": d.dist(
            "least(json_array_length(PATIENT_IDS::JSON), 10)", "patient_audit_searches", limit=12),
        "pre_enroll_has_match": d.dist(
            "CASE WHEN \"MATCH\" IS NULL OR \"MATCH\" = 'null' THEN 'no' ELSE 'yes' END",
            "activity_pre_enroll_identifications", limit=2),
        "verification_has_match": d.dist(
            "CASE WHEN \"MATCH\" IS NULL OR \"MATCH\" = 'null' THEN 'no' ELSE 'yes' END",
            "activity_verifications", limit=2),
        "demographic_types": d.dist("DEMOGRAPHIC_TYPES", "activity_demographic_identifications", limit=6),
        "creation_dob_year": d.dist("substr(DATE_OF_BIRTH,1,3) || '0s'", "patient_audit_creations", limit=15),
    }

    # -- cross-table structure the gold views join on --------------------------------------------
    cr, de, pe, rd = (d.csv(t) for t in (
        "patient_audit_creations", "patient_audit_deletions", "activity_pre_enroll_identifications",
        "patient_audit_reads"))
    created = f"(SELECT TENANT_ID, PATIENT_ID, min(OCCURRED_AT::timestamp) created FROM {cr} GROUP BY 1, 2)"
    out["structure"] = {
        "creation_shares_workflow_with_pre_enroll": round(d.one(
            f"SELECT avg((p.w IS NOT NULL)::int) v FROM (SELECT TENANT_ID, WORKFLOW_ID FROM {cr} WHERE WORKFLOW_ID <> '') c "
            f"LEFT JOIN (SELECT DISTINCT TENANT_ID t, WORKFLOW_ID w FROM {pe}) p ON p.t = c.TENANT_ID AND p.w = c.WORKFLOW_ID")["v"], 4),
        "deletion_has_creation": round(d.one(
            f"SELECT avg((c.PATIENT_ID IS NOT NULL)::int) v FROM {de} d LEFT JOIN {created} c USING (TENANT_ID, PATIENT_ID)")["v"], 4),
        "read_has_creation": round(d.one(
            f"SELECT avg((c.PATIENT_ID IS NOT NULL)::int) v FROM {rd} d LEFT JOIN {created} c USING (TENANT_ID, PATIENT_ID)")["v"], 4),
        "deleted_patients_per_created_patient": round(d.one(
            f"SELECT (SELECT count(DISTINCT TENANT_ID || PATIENT_ID) FROM {de}) / "
            f"(SELECT count(DISTINCT TENANT_ID || PATIENT_ID) FROM {cr}) v")["v"], 4),
        "deletion_delay_days_quantiles": d.one(
            f"SELECT quantile_cont(date_diff('day', c.created, d.OCCURRED_AT::timestamp), [.1,.25,.5,.75,.9,.99]) v "
            f"FROM {de} d JOIN {created} c USING (TENANT_ID, PATIENT_ID)")["v"],
        "deletion_before_creation": round(d.one(
            f"SELECT avg((d.OCCURRED_AT::timestamp < c.created)::int) v FROM {de} d JOIN {created} c USING (TENANT_ID, PATIENT_ID)")["v"], 4),
        "activity_extract_events_per_patient_quantiles": d.one(
            f"SELECT quantile_cont(n, [.5,.9,.99,.999]) v FROM (SELECT count(*) n FROM {d.csv('activity_extract')} GROUP BY TENANT_ID, PATIENT_ID)")["v"],
        "audit_extract_events_per_patient_quantiles": d.one(
            f"SELECT quantile_cont(n, [.5,.9,.99,.999]) v FROM (SELECT count(*) n FROM {d.csv('audit_extract')} GROUP BY PATIENT_ID)")["v"],
        "patients_inactive_over_months": {
            str(m): round(d.one(
                f"SELECT avg((m < now() - INTERVAL {m} MONTH)::int) v FROM "
                f"(SELECT max(ACTIVITY_DATE::timestamp) m FROM {d.csv('activity_extract')} GROUP BY TENANT_ID, PATIENT_ID)")["v"], 4)
            for m in (6, 12, 24, 36)},
    }

    # -- face biometric enrollments and licenses -------------------------------------------------
    fb = d.csv("face_biometric_enrollments")
    out["face_biometric"] = {
        "null_authenticator": round(d.one(f"SELECT {null_rate('AUTHENTICATOR_ID')} v FROM {fb}")["v"], 5),
        "distinct_catalogs": d.one(f"SELECT count(DISTINCT CATALOG_ID) v FROM {fb}")["v"],
        "rows_per_tenant_user_authenticator_quantiles": d.one(
            f"SELECT quantile_cont(n, [.5,.99,.999]) v FROM (SELECT count(*) n FROM {fb} GROUP BY TENANT_ID, USER_ID, AUTHENTICATOR_ID)")["v"],
        "device_info": d.dist(
            "CASE WHEN DEVICE_INFO IS NULL THEN 'null' WHEN json_extract_string(DEVICE_INFO::JSON, '$.deviceId') = '' THEN 'empty-ids' ELSE 'populated' END",
            "face_biometric_enrollments", limit=4),
        "liveness_probability_sentinel": d.dist(
            "CASE WHEN ANALYSIS_RESULT IS NULL THEN 'null' WHEN try_cast(json_extract_string(ANALYSIS_RESULT::JSON, '$.livenessProbability') AS DOUBLE) < 0 THEN 'negative' ELSE 'scored' END",
            "face_biometric_enrollments", limit=4),
    }
    el = d.csv("enrollment_licenses")
    out["enrollment_licenses"] = {
        "deleted_share": round(d.one(f"SELECT avg(({'DELETED_DATE'} IS NOT NULL AND DELETED_DATE <> '')::int) v FROM {el}")["v"], 4),
        "license_days_quantiles": d.one(
            f"SELECT quantile_cont(date_diff('day', ENROLLED_DATE::timestamp, LICENSE_END_DATE::timestamp), [.1,.5,.9]) v "
            f"FROM {el} WHERE LICENSE_END_DATE <> ''")["v"],
    }

    # -- data import -----------------------------------------------------------------------------
    di = d.csv("data_import_processing_result")
    out["data_import"] = {
        "jobs": d.one(f"SELECT count(DISTINCT IMPORT_JOB_ID) v FROM {di}")["v"],
        "rows_per_job_quantiles": d.one(
            f"SELECT quantile_cont(n, [.5,.9,.99]) v FROM (SELECT count(*) n FROM {di} GROUP BY IMPORT_JOB_ID)")["v"],
        "null_patient_id": round(d.one(f"SELECT {null_rate('PATIENT_ID')} v FROM {di}")["v"], 4),
    }

    # -- locations -------------------------------------------------------------------------------
    lo = d.csv("location")
    out["locations"] = {
        "tenants_with_locations": d.one(f"SELECT count(DISTINCT TENANT_ID) v FROM {lo}")["v"],
        "archived_share": round(d.one(f"SELECT avg((IS_ARCHIVED IN ('true','TRUE','True'))::int) v FROM {lo}")["v"], 4),
        "null_external_id": round(d.one(f"SELECT {null_rate('EXTERNAL_ID')} v FROM {lo}")["v"], 5),
        "per_tenant_quantiles": d.one(
            f"SELECT quantile_cont(n, [.5,.9,.99,1]) v FROM (SELECT count(*) n FROM {lo} GROUP BY TENANT_ID)")["v"],
        "activity_extract_location_share": round(1 - d.one(
            f"SELECT {null_rate('LOCATION_ID')} v FROM {d.csv('activity_extract')}")["v"], 5),
    }
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tables-dir", required=True, help="Directory of the Snowflake CSV extracts")
    p.add_argument("--output", default="snowflake_profile.json")
    p.add_argument("--memory-limit", default="4GB")
    p.add_argument("--threads", type=int, default=4)
    args = p.parse_args()
    result = profile(Duck(args.tables_dir, args.memory_limit, args.threads))
    with open(args.output, "w") as f:
        json.dump(result, f, indent=1, sort_keys=True)
        f.write("\n")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
