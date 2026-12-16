## IPA load testing ## 
The goal is to do load testing

We want to do the steps BUT instead of for kafka-generator, we want to make sql queries to put into ClickHouse 
- download all proto schemas into kafka-generator
- update kafka-generator to generate IPA events
- build a direct-to-db batch feature for generator?
- update generator to use sampling of data for more realistic generator
- add a manual mode to kafka-generator to send one-off events to kakfa




## Topic to Table Mapping
astra-ps-patient-audit-events-v2 = patient_audit_events
astra-ps-activity-events = activity_events
astra-pa-data-import-events = data_import_events
astra-ps-face-biometric-events-v2 = face_biometric_events
astra-ps-configuration-audit-events = configuration_audit_events
astra-ps-photo-events-v2 = photo_events
astra-ps-outbound-events = hl7_outbound_events


## Profile mode

By default the generator draws from built-in distributions. With `--profile` it draws from an
aggregate profile of the real Snowflake integration data, so volume tests see realistic tenant
skew, timelines, null rates and vocabularies.

```
cd synthetic

# 1. (re)build the profile from the downloaded Snowflake CSV extracts; needs the duckdb CLI, ~1 min
python3 -I profile_snowflake.py --tables-dir ../../snowflake_tables_int --output snowflake_profile.json \
    --memory-limit 2GB --threads 3

# 2. generate with it
python3 generate_data.py --profile snowflake_profile.json --rows 1000000
python3 generate_data.py --profile snowflake_profile.json --end-date 2026-06-30   # end the timeline earlier
python3 local_check.py --profile snowflake_profile.json                            # run the view checks on it
```

The profile is aggregates only (counts, rates, quantiles, rank-ordered tenant shares, product
vocabulary). It holds no tenant, patient, user, workflow or location id, no email and no name;
free-text columns are reduced to a class (`<uuid>`, `<email>`, `<base64>`, ...) which the
generator replaces with a synthetic value. Check it before committing a regenerated one. A
profile that is missing, not JSON, the wrong version or lacking a key is an error that names the
key; there is no fallback to the built-in distributions. Without `--profile` the output is
unchanged.

Modelled:
- One shared tenant space of ~1,400 tenants, heaviest first, weighted by the mean of the
  patient-audit, patient-read and activity-event concentrations (top tenant about half the rows, top 10
  about 98%).
- Timeline from the first to the last day in the data (Feb 2024 to the profile's last day),
  weighted by month.
- Empty-workflow rate and null-location rate per source table (deletions 76% empty workflow;
  96-100% of events carry no location), creations sharing a workflow with a pre-enroll about 59%
  of the time, deletions never before their creation and mostly the same day.
- Event mixes for activity and patient-audit events; categories (creation source with lowercase
  `registrar` dominant, sex, race, assurance, deleted-by, update types incl. `Photo` and
  `ReEnrollment`, face enrollment source, import results, ID-proofing templates and status);
  identifier, match and demographic-type shapes.
- Message metadata per source table: the real `version`, `eventName` (the category, e.g.
  `PatientAudit`, not the action type), `serviceName` (e.g. `pspatient`, `psfacebiometric`) and
  the always-empty `actorUserId`. Variants with no real counterpart (`WorkflowStarted`, photo
  events) keep the built-in values.
- Nullable columns left empty at their real rate (`created_by`, `created_at`, `read_at`,
  `searched_by`/`searched_at`, `deleted_at`, `old_value`/`new_value`, `consent_id`, per source
  table), and the empty-workflow rate of face identifications, verifications and deletions.
- Face analysis results carry one of the real model-configuration documents (model names,
  versions, scoring parameters) in `analysisResult_metadata`, not `{}`.
- `locations`: the 130 heaviest tenants own locations, 93% archived, counts per tenant follow the
  real quantiles but are capped at 2,000 per tenant (the real maximum is over 100,000 for one
  tenant), so the table has about 19,500 rows, not 140,000.

Not modelled:
- Single patients with huge event counts (one patient has over 297,000 audit events and 73,000
  activity events in the real data); here no patient has more than a handful.
- The face-biometric tenant spread: real face enrollments span ~28,000 tenants, here they use the
  same ~1,400 as everything else.
- Per-tenant retention settings and real created-by / read-by user populations (users are
  synthetic ids). Face-biometric device info and liveness sentinels are as in the built-in mode.

Things to expect from real-shaped data:
- Few rows reach `entitlements_usage`: 99.4% of ID-proofing inquiries are `sandbox`.
- `inactive_patients` is empty at the default 36-month retention, because the real data starts in
  Feb 2024 and only tenants configured with a shorter retention have inactive patients.
- With few entities per tenant, a small `--rows` run touches few tenants: the entity pool is
  rows/10, so 20,000 rows reach about two dozen tenants; 1,000,000 rows (pool 100,000) reach about 290.
- `local_check.py --profile` reports FAIL for branch checks the real shape rarely reaches
  (a deletion before its enrollment, ReEnrollment at tiny volumes, prod ID-proofing inquiries).
  Those checks assert the built-in shape, not a bug in the views.
- `locations` rows are written so that one INSERT never carries more than 100 tenants, the
  server's `max_partitions_per_insert_block` default (the table is partitioned by tenant).

## Running and loading (from inside `synthetic/`)

```
cd synthetic
python3 generate_data.py --rows 100000 --output-dir <dir>
python3 ../common/load_clickhouse.py --host <host> --password <pw> --input-dir <dir>   # shared HTTPS loader
python3 local_check.py                                                                 # needs the clickhouse binary at the repository root, or --clickhouse <path>
python3 -m unittest discover
```

`local_check.py` also finds the ch-schema-manager migrations by relative path
(`../../../../infra/helm/ch-schema-manager/migrations` from this folder); pass `--migrations <dir>` if the repository is
checked out elsewhere. Loading real Snowflake extracts into Bronze is a separate feature: see
`../snowflake_load/README.md`.
