# Why `inactive_patients` returned empty in the sandbox, and what the data must look like

Updated 2026-12-07 against migrations 00035-00053 (PR #47, `DATA-3314/silver-before-gold`).
The first version of this note (2026-12-03) was written against an earlier draft of the views:
its retention-config finding (#3) described a `name = 'Settings'` row that the merged design does
not read. Corrected below.

Check any change to the generator with `python3 -I local_check.py` (see "Verification").

## Root causes (all three had to be fixed)

### 1. `ActiveTenants` CTE: no Enrollment rows passed `source = 'patient'`

`inactive_patients` (00045) takes `ActiveTenants` from `face_biometric_events_silver` rows with
`action_type = 'Enrollment' AND source = 'patient'` that have no matching Deletion on
`(tenant_id, authenticator_id)`. The generator drew Enrollment sources from
`IPA / EHR / PORTAL / KIOSK / MOBILE`, so nothing matched.

**Fix:** Enrollment `enrollment_source` is `'patient'` for 85% of rows and `'registrar'` for the
rest (the minority exercises the `source = 'patient'` to `'Registrar'` mapping of
`activity_extract` arm 7).

### 2. `LatestPatientActivity`: every patient looked active

A patient is listed when `max(activity_date) <= now() - retention`. The default retention is
36 months, so as of late 2026 activity must predate about December 2023. All generated
timestamps were in 2024.

**Fix:** timestamps now span 2021-01-01 to 2026-12-01. The upper end matters for a second view:
`face_biometric_enrollment_licenses` (00050) counts only enrollments created on or after
2025-01-01, so data that stops at 2025-01-01 leaves it empty.

### 3. `DataRetentionPeriods`: per-tenant retention was never exercised

The merged view does not read a `'Settings'` row with `TenantId` / `DataRetentionPeriod`.
`configuration_settings_silver` (00040) keeps `configurationSnapshot_name = 'custom-settings'`
and extracts `Settings.minimumDataRetentionPeriod.Value` from the JSON value with
`JSONExtract`; `inactive_patients` takes the latest value per tenant (`argMax` by
`occurred_at`) and falls back to 36 months where there is none.

**Fix:** the generator emits `custom-settings` snapshots shaped
`{"Settings": {"minimumDataRetentionPeriod": {"Value": 24}}}` with a retention from
`[12, 24, 36, 48, 60]`, and about one in ten as `{"Settings": {}}` (no value, so the tenant
stays on 36 months). The earlier fix wrote `name = 'Settings'` rows, which the view filters out.

## What else the views need (found while checking the others)

Independent random rows almost never meet in the views' joins. The generator now derives
related rows from a shared entity index (tenant, patient, workflow, user, authenticator,
base time), so:

| View / branch | Needs | Before |
|---|---|---|
| `activity_extract` arm 1 (00044) | `PatientCreation` and `PreEnrollIdentification` with the same `(tenant_id, workflow_id)` | every row had its own random workflow: no `Success` or `SuccessWithDuplicateFound` rows |
| arm 2 `DuplicateFound` | pre-enroll with a match, no creation | matches were always present: no `Success` |
| arm 7 `ReEnrollment` | face `Enrollment` and a `PatientUpdate` of type `ReEnrollment` sharing `(tenant_id, workflow_id)` | no `ReEnrollment` update type, no shared workflow |
| arms 1, 2, 7 empty-id dedup | some events with `workflowId = ''` | never empty (3% now) |
| location columns | `location_id` equal to a `locations.id` of the same tenant | `loc_000001` strings; no `locations` rows |
| `audit_extract` deletion source (00046) | `PatientDeletion` for a patient that has a `PatientCreation` in the same tenant; some `deleted_by = 'Data retention policy'` | deletions picked patients at random |
| `audit_extract` `PhotoUpdate` | `PatientUpdate` with `updatedDemographicType = 'Photo'` | type was never `Photo` |
| `face_biometric_enrollment_licenses` (00050) | Deletion matching an Enrollment on `(tenant, user, authenticator, catalog)`; some deletions earlier than the enrollment (kept, as Snowflake V1.155) | all random: no deletions matched |
| `hl7_outbound_summary` `unsent_count` (00049) | `hl7_sent_timestamp IS NULL` and not processed | unsent rows carried `0`, which is not NULL |

New table: `locations` (00035) is generated as an eighth output (2000 rows, 50 tenants x 40
locations, whatever `--rows` says). Event `location_id` values are drawn from the event
tenant's own 40.

## View dependency chain

```
inactive_patients (00045)
├── face_biometric_events_silver (00039)   Enrollment source = 'patient'; Deletion by (tenant, authenticator)
├── configuration_settings_silver (00040)  name = 'custom-settings'; Settings.minimumDataRetentionPeriod.Value
└── activity_extract (00044)
    ├── patient_audit_events_silver (00037)
    ├── activity_events_silver (00038)
    ├── face_biometric_events_silver (00039)  ReEnrollment arm
    └── locations (00035)
```

All silver and gold views are plain `CREATE VIEW` (ADR-006 option 5): nothing is stored or
refreshed, they read Bronze at query time.

## Changes made

| File | Change |
|------|--------|
| `generate_data.py` | `_TS_MAX_MS` to 2026-12-01; `custom-settings` retention snapshots; shared entity index for cross-event joins; empty workflow ids; patient source labels; `Photo` and `ReEnrollment` update types; NULL `hl7_sent_timestamp` when unsent; UUID per-tenant location ids and a `locations` output; `--entity-pool` |
| `test_generate_data.py` | `TestInactivePatientsPrerequisites` rewritten for the current views; new `TestCorrelatedEntities`, `TestHl7Flags`, `TestLocations` |
| `local_check.py` | new: applies the real migrations to `clickhouse local`, loads generated data, asserts each view branch returns rows |

## Verification

`python3 -I local_check.py --rows 20000` applies 00021-00028, 00031-00032, 00035, 00037-00042 and
00044-00053 to a scratch database on the bundled `clickhouse` binary (26.11.1.2604), with a stub of
`icp_idv.idv_proofing_events_silver_mv` filled by the generator's opt-in `idv_proofing_events_silver_mv`
output (00051 and 00053 read it), and runs 40 checks. Result: all pass at 5,000 rows per table.
Against the generator committed at `HEAD` before the correlation work, 19 of the original 34 fail
(`inactive_patients`, `face_biometric_enrollment_licenses`, retention, `unsent_count`, location
columns and several `activity_extract` arms return 0).

Not covered: Cloud (26.6.1.2589) and the real IDV pipeline's data (the `icp_idv` rows are synthetic). The harness sets `query_plan_filter_push_down = 0` because 26.11 returns wrong
`activity_extract` counts with it on (design overview, section 7).
