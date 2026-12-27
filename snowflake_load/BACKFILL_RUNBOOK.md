# Backfill: id-filtered load of Snowflake extracts into Bronze

The extracts and every file made from them hold real patient data.
Keep them out of git and delete them when the load is verified.

```bash
# --- environment: set CUR_ENV, then run the steps in order. Each env has its own extract, first-event CSVs and gap report.
CUR_ENV=dev   # dev | int | staging | prod
SNOWFLAKE_DIR=/data/data-tmp/snowflake
case $CUR_ENV in
  dev) export CH_HOST=pcyzq7jfvs.us-east-2.aws.clickhouse.cloud ;;
  int|staging|prod) export CH_HOST="FILL-IN-HOST-FOR-$CUR_ENV" ;;   # step 1 fails until this is set
  *) unset CH_HOST; echo "unknown CUR_ENV: $CUR_ENV" >&2 ;;   # never keep a CH_HOST from an earlier session
esac
export CH_USER=ps_sf_backfill_loader                       # created by an admin in step 1
export CH_PASSWORD_FILE=$SNOWFLAKE_DIR/.ch_pw_$CUR_ENV    # read from a file, never from a command line
export TMPDIR=$SNOWFLAKE_DIR/tmp                          # /tmp is a small tmpfs
EXTRACT_DIR=$SNOWFLAKE_DIR/snowflake_tables_$CUR_ENV      # the extract CSVs
FILTERED_DIR=$SNOWFLAKE_DIR/filtered_$CUR_ENV             # filtered copies (step 3)
WORK_DIR=$SNOWFLAKE_DIR/work_$CUR_ENV                     # converted files (steps 5-6)
mkdir -p $TMPDIR
cd ~/dev/_archive/ipa-scale-up-gold/snowflake_load

# 1. access. An admin allowlists your IP and creates the loader user (SQL in "Access" below).
#    Then check connectivity, expect "Ok.". A reset or timeout means the IP allowlist (VPN address) is missing.
curl -sS -m 10 https://$CH_HOST:8443/ping

# 2. gaps before the load (read-only). Also saves the per-variant first-event CSVs into EXTRACT_DIR.
#    Weekly table: extract rows minus ClickHouse rows, positive = ClickHouse is missing events.
#    configuration_audit_events shows differences by design (the converter keeps only custom-settings rows).
python3 overlap_report.py --input-dir $EXTRACT_DIR --daily --export-first-events $EXTRACT_DIR

# 3. write copies of the extracts without the event ids ClickHouse already holds.
#    Stops and deletes its output if it finds < 99% of ClickHouse's rows per variant (ids not matching).
#    The ids are read now, so load soon after; if days pass, run this again.
python3 filter_extracts_by_ids.py --input-dir $EXTRACT_DIR --output-dir $FILTERED_DIR

# 4. trial dry run: preflight, schema check, 1,000 rows per file. Sends nothing.
python3 load_snowflake_extract.py --input-dir $FILTERED_DIR --allow-nonempty --dry-run --limit-rows 1000

# 5. convert everything and print the plan, then stop ("rerun with --yes" is expected).
#    Rows to load should equal the "to load" totals of step 3 (minus rows the converter skips on purpose).
python3 load_snowflake_extract.py --input-dir $FILTERED_DIR --allow-nonempty --work-dir $WORK_DIR --jobs 4

# 6. load. Smallest table first as a smoke test. --checks-up-to-extract-end keeps the live sink's rows out of
#    the count and fingerprint checks. NEVER rerun a table that already loaded (--allow-nonempty would load it
#    twice): after any stop, name only the tables that have not loaded. On a failed check, do not rerun.
load() {
  python3 load_snowflake_extract.py --work-dir $WORK_DIR --reuse-converted \
    --allow-nonempty --checks-up-to-extract-end --yes "$@"
}
load --tables data_import_events
load --tables locations patient_audit_events activity_events \
  face_biometric_events configuration_audit_events hl7_outbound_events

# 7. verify: rerun the gap report. Every variant should read 0/<days> in "days off" (config excepted).
python3 overlap_report.py --input-dir $EXTRACT_DIR --daily

# 8. clean up: an admin drops the loader user and removes your IP from the allowlist (SQL in "Access" below),
#    then delete the patient data and the password.
rm -rf $WORK_DIR $FILTERED_DIR
# rm -rf $EXTRACT_DIR; rm $CH_PASSWORD_FILE   # once the load is verified and nothing else needs the extracts
```

## Access: IP allowlist and loader user (steps 1 and 8)

Run the SQL in the ClickHouse Cloud SQL console as an admin.
The user name must equal `CH_USER`; the same name is used in every environment,
since each has its own server.

The IP allowlist is not SQL:
the Cloud IP access list is set in the Cloud console (or the Cloud API), not
with a statement.

1. Allowlist, step 1.
   While on the VPN, get the address to add (for example `curl -s ifconfig.me`).
   In the Cloud console, open the service's networking settings and add that
   address to the IP access list, with a description such as `ps backfill
   <env>`.
2. Unallowlist, step 8.
   Remove that entry in the same place once the load is verified.
   Leave any entry that was there before you started.

Create the loader user (step 1).
Generate the password into the password file first, so it never appears on a
command line or in a chat:
`(umask 077; openssl rand -base64 24 | tr -d '\n' > $CH_PASSWORD_FILE)`, then
paste its content into the statement below.

```sql
CREATE USER ps_sf_backfill_loader IDENTIFIED WITH sha256_password BY '<generated password>' VALID UNTIL '<a few days out, YYYY-MM-DD HH:MM:SS>';
GRANT INSERT, SELECT ON patient_secure.patient_audit_events       TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.activity_events            TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.data_import_events         TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.face_biometric_events      TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.configuration_audit_events TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.hl7_outbound_events        TO ps_sf_backfill_loader;
GRANT INSERT, SELECT ON patient_secure.locations                  TO ps_sf_backfill_loader;
SHOW GRANTS FOR ps_sf_backfill_loader;   -- expect exactly the 7 grants above
```

Delete the loader user (step 8):

```sql
DROP USER IF EXISTS ps_sf_backfill_loader;
```

## Env Status

### Dev

- [x] 1.
  Access:
  loader user created, connectivity OK
- [x] 2.
  Gap report before the load
- [x] 3.
  Id filter
- [x] 4.
  Trial dry run
- [x] 5.
  Convert and plan
- [x] 6.
  Load
- [x] 7.
  Verify
- [x] 8.
  Clean up
- [ ] 9.
  Follow up on the dev data issue (see "Dev data issue:
  follow-up" below)

### Integration

- [ ] 1.
  Access:
  loader user created, connectivity OK
- [ ] 2.
  Gap report before the load
- [ ] 3.
  Id filter
- [ ] 4.
  Trial dry run
- [ ] 5.
  Convert and plan
- [ ] 6.
  Load
- [ ] 7.
  Verify
- [ ] 8.
  Clean up

### Staging

- [ ] 1.
  Access:
  loader user created, connectivity OK
- [ ] 2.
  Gap report before the load
- [ ] 3.
  Id filter
- [ ] 4.
  Trial dry run
- [ ] 5.
  Convert and plan
- [ ] 6.
  Load
- [ ] 7.
  Verify
- [ ] 8.
  Clean up

### Prod

- [ ] 1.
  Access:
  loader user created, connectivity OK
- [ ] 2.
  Gap report before the load
- [ ] 3.
  Id filter
- [ ] 4.
  Trial dry run
- [ ] 5.
  Convert and plan
- [ ] 6.
  Load
- [ ] 7.
  Verify
- [ ] 8.
  Clean up

## Notes

- `--checks-up-to-extract-end` is on branch
  `fix/bound-load-checks-to-extract-end` and is not merged.
- Why not `--overlap skip`:
  it cuts each table at its earliest event and never loads the live window, so
  the events the sink missed stay missing.
  `--overlap replace` deletes by time only and would remove variants that have
  no extract source.
- Empty in every converted row:
  `metadata_actorUserId`, config `metadata_workflowId`, `*_locationId` on
  `PatientDeletion`/`PatientRead`/`PatientSearch`, five face `deviceInfo`
  columns, face `Deletion` `createdBy` and `createdAt`.
- Skipped on purpose:
  rows whose `ACTION_TYPE` is another variant (36 in dev), and the
  off-by-default sources.
- Dev scale:
  32,975,977 rows, `patient_audit_events` (22.8 million) took about 15 minutes.
- Do not reuse dev's dates or first-event CSVs for another environment.

## Dev data issue: follow-up

Written for a fresh session with no memory of the dev backfill.
Everything below was measured in dev during the backfill; none of it has been
checked in integration, staging or prod.
Two separate questions are open:
why ClickHouse lost events (1), and whether to load old configuration rows (2).

### 1. The live sink dropped about 73,000 events in dev

Setup:
Snowflake and ClickHouse each get the same unfiltered Kafka topics through
Confluent connectors.
The ClickHouse sink for the Patient Secure tables is connector
`clickhouse-ps-data-dev` (added in `icp-iac-envs` #2036, commit `95cbee08`,
merged 2026-11-02).
ClickHouse's first event is 2026-10-26 13:37 UTC for most tables (face biometric
2026-11-03 09:01, hl7 2026-10-26 12:26).
`overlap_report.py --daily` compared per-day counts of the Snowflake extract (up
to 2026-12-14) with ClickHouse.

What was found (net rows the extract has that ClickHouse lacked, from the 10-26
to 12-14 window):

| Pattern | Variants | Shape |
| --- | --- | --- |
| A | `PatientSearch`, `PatientRead`, `PatientDeletion`, `DataImportProcessingResult`, `ConfigurationSnapshot`, `PhotoUpload` | short in the first 2-3 weeks (`PatientDeletion` about 26,900 and 14,000 in the first two weeks), zero after about 11-16 |
| B | `PatientCreation`, `PatientUpdate`, `PreEnrollIdentification`, `Identification`, `Verification`, `EmergencySearch`, face `Enrollment` | short by a roughly constant amount every day until 2026-11-30, zero from 12-01 |
| none | face `Deletion`, `DemographicIdentification` | no gap |

The newest missing event per table, from the load's checks, marks when each gap
ended (UTC):
`hl7_outbound_events` 2026-11-10 00:22:37, `data_import_events` 00:26:25,
`configuration_audit_events` 00:28:07; `patient_audit_events` and
`face_biometric_events` 2026-11-30 15:59:42, `activity_events` 16:02:46.
The `patient_audit_events` figure is the maximum over its variants, so the end
of the Pattern A audit variants (11-10 to 11-16) is not known to the second.
Every ClickHouse row in that range was found in the extract (100% match per
variant), so ClickHouse lost events and Snowflake did not.
All of it has been backfilled; the dev tables now match Snowflake by day (see
Env Status).

Already ruled out (do not redo):

- `icp-iac-envs` #2539 (commit `08ff7cdb`, merged 2026-12-08):
  moves the `eamc-audit-events-v1` topic to its own connector; it does not touch
  Patient Secure topics.
- Connector config:
  `dev/env-confluent-cloud.yaml` has had no change to `clickhouse-ps-data-dev`
  since #2036 (`flatten_unions:
  "true"` was already there).
  The 2026-11-27 `flatten_unions` commit (`cb040562`, #2443) is for
  `clickhouse-data-dev`, a different connector.
  DLQ retention commit `aa345666` covers only the `eam-audit-events-bronze`
  topics.
- Schema migrations in `ch-schema-manager` (merged to `dev` = applied to dev):
  00031-00032 on 11-13, 00033-00034 on 11-19, 00035 on 12-03.
  None falls on 11-10 or 11-30, and 00031-00032 only touch `activity_events` and
  `face_biometric_events`.

Not known, and the likely places to look:

- The Confluent Cloud error and dead-letter state of `clickhouse-ps-data-dev`
  just before 2026-11-10 00:25 UTC and 2026-11-30 16:00 UTC.
  Whether it has a dead-letter topic or `errors.tolerance=all` is not visible in
  this repo; the shared `astra-iac` module may set defaults.
- Deploys of the service that publishes the Patient Secure events around those
  two times (the work behind #2036 is tracked as PSA-10284 and DATA-3297,
  retiring the Snowflake dependency in `ps-dwh-mgmt-svc`).
- Whether the missed events concentrate in a few tenants.
  The filtered CSVs (`filtered_dev`, if not deleted yet) hold exactly the rows
  ClickHouse lacked before the load.
  Group them by `TENANT_ID` and `OCCURRED_AT` day, and print counts only.
- The Kafka topic retention, which decides whether a replay is possible at all.
- Integration, staging and prod:
  run step 2 (gap report) there before loading; the same two cutover times may
  show up.

Evidence files in this directory, untracked and counts only (keep them out of
the PR):
`results-part2.txt` is the load output (the "checks count events up to ..."
lines give the gap-end times above), `results-part3.txt` is the post-load gap
report.
`results-part1.txt` was not reviewed.

### 2. Historic configuration rows were not loaded

The converter keeps only `custom-settings` rows of `configuration_audit` unless
`--all-config` is given.
In dev it filtered out 379,575 rows from the filtered file, which are therefore
not in ClickHouse.
Since about 2026-11-10 the live feed holds every `ConfigurationSnapshot` row,
not only `custom-settings`, so the gap report shows about 349,000 net
differences in `configuration_audit_events` up to 2026-11-09 and zero after.
Decide first whether those rows matter:
read `00041_create_ps_configuration_settings_silver.sql` in `ch-schema-manager`
to see which rows the Silver view uses.
Row counts in the dev extract by `NAME` (counts from the unfiltered file; the
filtered file, made before the load, held 434,248 rows):
`FHIR` 108,815, `DATA_IMPORT` 82,843, `HL7_OUTBOUND` 66,347, `role-groups`
63,318, `custom-settings` 54,673, `OIDC_CLIENT` 47,558, `location-settings`
5,651, `Settings` 3,828, empty 1,214, `camera-settings` 1 (filtered file); the
full extract has 464,291 rows, 59,978 of them `custom-settings`.
The 379,575 rows the converter skipped are everything except `custom-settings`
in the filtered file.

If they matter, follow 2a below.

### 2a. Load only the missing configuration rows (dev)

Adds the 379,575 `configuration_audit` rows the first load skipped, and nothing
else.
Not run yet; the filter needs ClickHouse access.
Skip this if the dev tables are being deleted and reimported with
`--all-config`.

Needs the loader user and IP allowlist from step 1 (step 8 dropped them), with
its password in `$CH_PASSWORD_FILE`.
Keep `snowflake_tables_dev` until this is done.

```bash
# environment (dev)
SNOWFLAKE_DIR=/data/data-tmp/snowflake
export CH_HOST=pcyzq7jfvs.us-east-2.aws.clickhouse.cloud
export CH_USER=ps_sf_backfill_loader
export CH_PASSWORD_FILE=$SNOWFLAKE_DIR/.ch_pw_dev
export TMPDIR=$SNOWFLAKE_DIR/tmp
EXTRACT_DIR=$SNOWFLAKE_DIR/snowflake_tables_dev
CONFIG_FILTERED_DIR=$SNOWFLAKE_DIR/filtered_config_dev   # must not exist or be empty
CONFIG_WORK_DIR=$SNOWFLAKE_DIR/work_config_dev
mkdir -p $TMPDIR
cd ~/dev/_archive/ipa-scale-up-gold/snowflake_load

# a. connectivity, expect "Ok."
curl -sS -m 10 https://$CH_HOST:8443/ping

# b. keep only the configuration rows ClickHouse lacks.
#    Expect "to load" for configuration_audit.csv of about 379,575. Much higher: the filter is
#    not finding the loaded rows, stop. Much lower: someone already loaded them, stop.
python3 filter_extracts_by_ids.py --input-dir $EXTRACT_DIR --output-dir $CONFIG_FILTERED_DIR \
  --only-table configuration_audit_events

# c. trial dry run: preflight, schema check, 1,000 rows. Sends nothing.
#    --tables does not narrow the conversion, which wants every extract file; --exclude leaves the others out.
python3 load_snowflake_extract.py --input-dir $CONFIG_FILTERED_DIR --tables configuration_audit_events \
  --exclude patient_audit_events activity_events data_import_events face_biometric_events \
  hl7_outbound_events photo_events locations \
  --all-config --allow-nonempty --dry-run --limit-rows 1000

# d. convert and print the plan, then stop ("rerun with --yes" is expected).
#    Rows to load should equal the "to load" figure from b.
python3 load_snowflake_extract.py --input-dir $CONFIG_FILTERED_DIR --tables configuration_audit_events \
  --exclude patient_audit_events activity_events data_import_events face_biometric_events \
  hl7_outbound_events photo_events locations \
  --all-config --allow-nonempty --work-dir $CONFIG_WORK_DIR --jobs 4

# e. load. Run once: --allow-nonempty would load the rows twice on a rerun. On a failed check, do not rerun.
python3 load_snowflake_extract.py --work-dir $CONFIG_WORK_DIR --reuse-converted --tables configuration_audit_events \
  --all-config --allow-nonempty --checks-up-to-extract-end --yes

# f. verify: the configuration_audit_events rows of the gap report should now show GAP 0
python3 overlap_report.py --input-dir $EXTRACT_DIR --daily

# g. clean up: delete the patient data, then ask an admin to drop the loader user and the IP entry (step 8)
rm -rf $CONFIG_WORK_DIR $CONFIG_FILTERED_DIR
```

Do not reconvert the old `filtered_dev` file:
it contains the 54,673 rows already loaded.

### 3. Small items

- 36 `ConfigurationSnapshot` events sit in the Snowflake patient-updates table
  and are skipped by the converter; whoever maintains that table should know.
- Columns that are empty in every backfilled row are listed in Notes above; live
  rows probably have them, so backfilled history cannot be filtered by actor or
  location.
