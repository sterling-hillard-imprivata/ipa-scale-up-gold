"""The SQL checks that show generated data reaches every branch of the patient_secure views.

Each check is a query that returns one number and the result it must have. local_check.py runs
them against a scratch `clickhouse local` database, and cloud_check.py runs the same list
against a ClickHouse Cloud sandbox (CHECKS only; IDV_CHECKS need the stubbed icp_idv table).
"""

from typing import NamedTuple


class Check(NamedTuple):
    """One SQL query that returns a number, and the result it must have."""
    name: str
    sql: str
    minimum: int   # the result must be at least this; 0 means it must be exactly 0

    def passes(self, value: int) -> bool:
        return value == 0 if self.minimum == 0 else value >= self.minimum


# entitlements_usage is a parameterized view; the window covers all generated timestamps.
ENT_USAGE = ("SELECT sum(entitlement_usage) FROM patient_secure.entitlements_usage("
             "tenants=[], source='', start_datetime=toDateTime64('2021-01-01 00:00:00', 3, 'UTC'), "
             "end_datetime=toDateTime64('2027-01-01 00:00:00', 3, 'UTC')) "
             "WHERE entitlement_type = '{t}'")

# Each check pins one branch of a view that the generator has to reach; the comments name the
# migration that defines the view.
CHECKS = [
    # 00044 activity_extract arms
    Check("activity_extract: Enrollment/Success (arm 1)",
          "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' "
          "AND activity_subtype='Success'", 1),
    Check("activity_extract: Enrollment/SuccessWithDuplicateFound (arm 1)",
          "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' "
          "AND activity_subtype='SuccessWithDuplicateFound'", 1),
    Check("activity_extract: Enrollment/DuplicateFound (arm 2)",
          "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Enrollment' "
          "AND activity_subtype='DuplicateFound'", 1),
    Check("activity_extract: Identification (arm 3)",
          "SELECT count() FROM patient_secure.activity_extract "
          "WHERE activity_type='Identification' "
          "AND activity_subtype IN ('Success','MultipleMatchesFound','Failed')", 1),
    Check("activity_extract: Identification/MultipleMatches* (arm 4)",
          "SELECT count() FROM patient_secure.activity_extract "
          "WHERE activity_subtype IN ('MultipleMatchesSuccess','MultipleMatchesFailed')", 1),
    Check("activity_extract: Verification (arm 5)",
          "SELECT count() FROM patient_secure.activity_extract WHERE activity_type='Verification'", 1),
    Check("activity_extract: EmergencySearch (arm 6)",
          "SELECT count() FROM patient_secure.activity_extract "
          "WHERE activity_type='EmergencySearch'", 1),
    Check("activity_extract: Enrollment/ReEnrollment (arm 7)",
          "SELECT count() FROM patient_secure.activity_extract "
          "WHERE activity_subtype='ReEnrollment'", 1),
    Check("activity_extract: ReEnrollment source 'Registrar' (arm 7)",
          "SELECT count() FROM patient_secure.activity_extract "
          "WHERE activity_subtype='ReEnrollment' AND source='Registrar'", 1),
    Check("activity_extract: empty workflow_id kept (arms 1, 2, 7)",
          "SELECT count() FROM patient_secure.activity_extract WHERE workflow_id=''", 1),
    Check("activity_extract: location resolves from locations (00035 join)",
          "SELECT count() FROM patient_secure.activity_extract WHERE location_name IS NOT NULL", 1),
    Check("activity_extract: location_id without a locations row is NULL",
          "SELECT count() FROM patient_secure.activity_extract WHERE location_id != '' "
          "AND location_name IS NULL", 0),
    # 00040 + 00045
    Check("configuration_settings_silver: retention parsed from custom-settings (00040)",
          "SELECT count() FROM patient_secure.configuration_settings_silver "
          "WHERE data_retention_period_months IS NOT NULL", 1),
    Check("configuration_settings_silver: snapshot without a retention value is NULL",
          "SELECT count() FROM patient_secure.configuration_settings_silver "
          "WHERE data_retention_period_months IS NULL", 1),
    Check("inactive_patients returns rows (00045)",
          "SELECT count() FROM patient_secure.inactive_patients", 1),
    Check("inactive_patients: some patients are still active (not every patient listed)",
          # a join of two one-row subqueries: a scalar subquery over the UNION ALL activity_extract printed
          # its result once per stream (5 to 14 times) on clickhouse local 26.11
          "SELECT a.n - b.n FROM (SELECT uniqExact(tenant_id, patient_id) AS n "
          "FROM patient_secure.activity_extract "
          "WHERE patient_id != '') AS a CROSS JOIN (SELECT count() AS n "
          "FROM patient_secure.inactive_patients) AS b", 1),
    Check("inactive_patients: a tenant with a non-default retention has inactive patients",
          "SELECT uniqExact(ip.tenant_id) FROM patient_secure.inactive_patients ip INNER JOIN "
          "(SELECT tenant_id FROM patient_secure.configuration_settings_silver "
          "WHERE data_retention_period_months IS NOT NULL "
          " AND data_retention_period_months != 36) c ON ip.tenant_id = c.tenant_id", 1),
    # 00046 / 00047 / 00048
    Check("audit_extract: PatientCreation",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientCreation'", 1),
    Check("audit_extract: PatientSearch",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientSearch'", 1),
    Check("audit_extract: PatientDeletion",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion'", 1),
    Check("audit_extract: PatientUpdate",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientUpdate'", 1),
    Check("audit_extract: PhotoUpdate (updated_demographic_type = 'Photo')",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PhotoUpdate'", 1),
    Check("audit_extract: deletion takes the original enrollment source (join to creation)",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion' "
          "AND created_by IN ('Data import','Account creation','Account access','Remote "
          "enrollment','Kiosk')", 1),
    Check("audit_extract: deletion by 'Data retention policy' passes through",
          "SELECT count() FROM patient_secure.audit_extract WHERE event_type='PatientDeletion' "
          "AND created_by='Data retention policy'", 1),
    Check("patient_update_history returns rows",
          "SELECT count() FROM patient_secure.patient_update_history", 1),
    Check("imported_data returns rows",
          "SELECT count() FROM patient_secure.imported_data", 1),
    # 00049
    Check("hl7_outbound_summary: failed_count",
          "SELECT sum(failed_count) FROM patient_secure.hl7_outbound_summary", 1),
    Check("hl7_outbound_summary: successful_count",
          "SELECT sum(successful_count) FROM patient_secure.hl7_outbound_summary", 1),
    Check("hl7_outbound_summary: unsent_count (needs NULL sent timestamp and not processed)",
          "SELECT sum(unsent_count) FROM patient_secure.hl7_outbound_summary", 1),
    # 00050
    Check("face_biometric_enrollment_licenses returns rows (enrollments on or after 2025-01-01)",
          "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses", 1),
    Check("face_biometric_enrollment_licenses: fully deleted users have deleted_at and license_end_date",
          "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses "
          "WHERE deleted_at IS NOT NULL AND license_end_date IS NOT NULL", 1),
    Check("face_biometric_enrollment_licenses: users still licensed (no deletion)",
          "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses "
          "WHERE deleted_at IS NULL", 1),
    Check("face_biometric_enrollment_licenses: a deletion earlier than its enrollment is kept "
          "(parity with V1.155)",
          "SELECT count() FROM patient_secure.face_biometric_enrollment_licenses "
          "WHERE deleted_at < enrolled_at", 1),
    # 00052
    Check("activity_summary returns rows",
          "SELECT count() FROM patient_secure.activity_summary", 1),
]

# Run by local_check.py only. cloud_check.py imports CHECKS and rewrites every patient_secure.<view> into a
# tenant-scoped subquery, which cannot express a parameterized view, and icp_idv is the real pipeline's
# table there, not this project's stub.
IDV_CHECKS = [
    # 00051 / 00053 (read icp_idv)
    Check("idv_entitlement_inquiries returns rows",
          "SELECT count() FROM patient_secure.idv_entitlement_inquiries", 1),
    Check("idv_entitlement_inquiries: only finished inquiries (one row per inquiry_id)",
          "SELECT count() - uniqExact(tenant_id, inquiry_id) "
          "FROM patient_secure.idv_entitlement_inquiries", 0),
    Check("idv_entitlement_inquiries: unfinished or zero-verification inquiries excluded",
          "SELECT count() FROM patient_secure.idv_entitlement_inquiries WHERE inquiry_id IN "
          "(SELECT inquiry_id FROM icp_idv.idv_proofing_events_silver_mv GROUP BY inquiry_id "
          " HAVING countIf(event_type = 'inquiryCompleted' AND verification_count > 0) = 0)", 0),
    Check("entitlements_usage: patient-secure-idv > 0",
          ENT_USAGE.format(t="patient-secure-idv"), 1),
    Check("entitlements_usage: eam-idv > 0",
          ENT_USAGE.format(t="eam-idv"), 1),
    Check("entitlements_usage: patient-secure-identity > 0",
          ENT_USAGE.format(t="patient-secure-identity"), 1),
]
