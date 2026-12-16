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
# 1. (re)build the profile from the downloaded Snowflake CSV extracts; needs the duckdb CLI, ~1 min
python3 -I profile_snowflake.py --tables-dir ../snowflake_tables_int --output snowflake_profile.json \
    --memory-limit 2GB --threads 3

# 2. generate with it
python generate_data.py --profile snowflake_profile.json --rows 1000000
python generate_data.py --profile snowflake_profile.json --end-date 2026-06-30   # end the timeline earlier
python local_check.py --profile snowflake_profile.json                            # run the view checks on it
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


## Loading the Snowflake extracts into Bronze

`convert_snowflake_extract.py` turns the event-level CSV extracts of the Snowflake dev tables into
`<bronze_table>__<Variant>.csv.gz` files, the layout `load_clickhouse.py` loads (the header is the Bronze column
names; columns without a source are left out and take their defaults). `load_snowflake_extract.py` converts and
loads them one table at a time and checks the counts.

**The extracts and the converted files hold real patient data** (names, emails, dates of birth, patient ids). Keep
both out of git (the converter refuses an output directory inside this repo, and `.gitignore` covers
`*.csv.gz`), never paste a row into a chat or ticket, and delete the converted files after the load. Both
scripts print counts, column names and file names only. A value in an error message is shown as a mask
(letters `a`, digits `9`).

### Prerequisites

- The Bronze tables exist in `patient_secure`: migrations 00021-00025, 00027, 00028 (the event tables),
  00031, 00032 (flattened activity and face columns) and 00035 (`locations`). 00038-00054 are only needed for the
  Silver and Gold views. The scripts do not create tables; the preflight stops if one is missing.
- Python 3.10+, no packages. The extract directory with the 24 CSVs; free disk for the converted files (gzip, a fraction of the extracts' size).
- A loader user, created once by an admin (the default admin user is only for this and for the clean-up):

```sql
CREATE USER ps_dev_loader IDENTIFIED WITH sha256_password BY '<generated password>' VALID UNTIL '<a few days out>';
GRANT INSERT, SELECT ON patient_secure.patient_audit_events      TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.activity_events           TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.data_import_events        TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.face_biometric_events     TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.configuration_audit_events TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.hl7_outbound_events       TO ps_dev_loader;
GRANT INSERT, SELECT ON patient_secure.locations                 TO ps_dev_loader;
-- afterwards:  DROP USER ps_dev_loader;
```

With exactly these grants a `CSVWithNames` insert works and DROP and ALTER are denied. The user cannot TRUNCATE.

### Commands

```
export CH_HOST=<host>  CH_USER=ps_dev_loader
export CH_PASSWORD_FILE=<path of a file holding the password>      # or CH_PASSWORD; never on a command line

# 1. preflight, a 1,000-row trial conversion, a parse of the trial files; sends nothing
python3 load_snowflake_extract.py --input-dir <extracts> --dry-run

# 2. convert everything, print the plan (tables, files, MB, rows to load, rows already there), stop
python3 load_snowflake_extract.py --input-dir <extracts> --work-dir <empty dir outside the repo> --jobs 4

# 3. load, table by table, without converting again
python3 load_snowflake_extract.py --work-dir <same dir> --reuse-converted --yes
```

Order: locations, patient_audit_events, activity_events, data_import_events, face_biometric_events,
configuration_audit_events, hl7_outbound_events. After each table the driver compares `SELECT count()` with the
rows the conversion wrote and stops at the first mismatch or error. A table that already has rows is refused
(a rerun would load each row twice) unless `--allow-nonempty`. `--yes` is required for any insert.
The password comes from the environment only; the driver has no password option.

To run the pieces by hand: `convert_snowflake_extract.py --input-dir <extracts> --output-dir <dir> --jobs 4` and
`load_clickhouse.py --host $CH_HOST --user ps_dev_loader --database patient_secure --input-dir <dir> [--tables <table>]`
(password from `CH_PASSWORD_FILE` or `CH_PASSWORD`; HTTPS on 8443).

What is converted: the default tables only. `patient_audit_consent_saves` holds first names, last names and emails
and is excluded unless you pass `--include consent_saves` (a warning is printed). Also off, because no view reads
them: pre-demographics-update verifications, face identifications, verifications, analysis results and photos
(`--include <name>`). `configuration_audit` keeps only the `custom-settings` rows (`--all-config` keeps all). `data_import.csv` is not
converted. `--idv` converts `id_proofing_inquiries` into `icp_idv.idv_proofing_events_silver_mv` rows, which the
driver does not load (the table is owned by the IDV pipeline).

### When a load fails

A failed table is partially loaded. The loader user cannot TRUNCATE, and a rerun would load the rows that
already arrived a second time, so never rerun blindly.
1. Read the driver's message: it names the table and, for a count mismatch, the numbers.
2. An admin runs `TRUNCATE TABLE patient_secure.<table>;`
3. Rerun for that table only: `python3 load_snowflake_extract.py --work-dir <same dir> --reuse-converted --tables <table> --yes`,
   then the tables after it in one run: `--tables <failed table> <next table> ...` (finished tables are refused as non-empty).
4. A conversion error (the file, row and column are named, the value is shown as a mask) loads nothing; fix or
   report it, nothing needs cleaning. A mismatch can also mean the work directory held a stale file; use an empty one.
5. Loading with `load_clickhouse.py` directly: `--skip-inserts` applies to SQL files only, so for CSV the unit of
   resume is a whole table.

### Expected row counts

The plan printout (and `<work-dir>/conversion-report.json`) lists, per file, rows read, filtered and written. Rows written
per Bronze table is what `SELECT count() FROM patient_secure.<table>` must return after the load of an empty table;
the driver checks this. `rows_filtered` is nonzero only for `configuration_audit` (rows other than `custom-settings`).
Silver views dedup and filter by action type, so their counts are slightly lower than Bronze (a trial of 2,000
rows per table gave 9,999 of 10,000 in `patient_audit_events_silver` and 1,924 of 2,000 in `configuration_settings_silver`).

### Running this with Claude Code

A colleague can ask a Claude Code session in this directory to run the load.

Environment contract: `CH_HOST`, `CH_USER=ps_dev_loader`, and `CH_PASSWORD_FILE` (preferred) or `CH_PASSWORD`, set in the
shell that starts Claude Code. Use `ps_dev_loader`, not `default`; the default admin is only for creating
that user once and for the clean-up. The assistant is not given the password in the conversation.

Prompt to give it:

```
Load the Snowflake extracts in <extract dir> into patient_secure on $CH_HOST, following the section
"Loading the Snowflake extracts into Bronze" of index.md in this directory. The connection is in CH_HOST, CH_USER and
CH_PASSWORD_FILE (or CH_PASSWORD); use load_snowflake_extract.py. Run the --dry-run preflight first and tell me the
result. Then convert, read the plan back to me (tables, file sizes, rows to load, rows already there) and wait for
my explicit go before running anything with --yes. Load table by table and verify the counts. Report counts only.
```

Rules the assistant follows:
- Never print, echo, log or paste the password, and never put it on a command line. Never print, quote or summarize any
  real value (names, emails, dates of birth, patient ids, row contents), not from the extracts, the converted files or
  ClickHouse error text; report counts, table names, file names and column names only.
- Run the `--dry-run` preflight first. Read the plan back and get the colleague's explicit go before any `--yes`.
- Load one table at a time and check each count against the conversion. At the first error or mismatch stop, report
  the message, and do not rerun: the table is partially loaded and an admin must TRUNCATE it (see "When a load fails").
- Do not use `--allow-nonempty` or `--include consent_saves` unless the colleague asks for it explicitly. Consent saves
  is excluded by default; it holds names and emails.
- Do not commit anything, and keep the work directory outside the repository.
- At the end, report the final counts and remind the colleague to `DROP USER ps_dev_loader` (the admin) and to delete
  the converted files in the work directory.

### Known limits

- A Snowflake CSV cannot tell NULL from an empty string: an empty cell is NULL in a Nullable column and `''` otherwise.
- `OCCURRED_AT` and the other timestamps are read as UTC; epoch milliseconds drop sub-millisecond digits.
- A match without `matchingScore` (about a fifth of the matches in the first rows) or a tuple element missing from the
  JSON is loaded as the type's default (0 for the score); the conversion report counts these.
- Without a source (not produced): the WorkflowStarted, ServiceDeskVerification and PhotoUpdated variants; the
  `serviceDeskVerification_*` columns. In the first rows of the extracts the `*_locationId` columns of most variants,
  `deletion_createdBy/At`, `patientCreated_consentId` and the `livenessValidness_*` and `deviceInfo_*` fields of the
  enrollment analysis results were empty; the report lists what each full conversion leaves empty.
- `locations.loaded_at` takes the load time. The loader cuts a `locations` chunk at 100 tenants; the dev extract has fewer.
- Throughput: `face_biometric_enrollments` (1.2 GB, 811,678 rows) converts in about 53 s in one process (about 15,000 rows/s).
