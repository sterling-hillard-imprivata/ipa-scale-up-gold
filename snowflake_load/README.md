# Snowflake extract loading

Loads the event-level CSV extracts of the Snowflake dev tables into the ClickHouse Bronze tables. Run every command
below from inside this folder (`cd snowflake_load`); the tests run with `python3 -m unittest discover`. The HTTPS loader
it drives lives in `../common/load_clickhouse.py`. Synthetic data generation is a separate feature: see
`../synthetic/README.md`.

## Exporting from Snowflake

`export_snowflake_extracts.py` replaces running `snow sql ... --format csv -q "select * from <table>" > <table>.csv` by
hand for each table. It writes one `<table>.csv` per table (the table name lower-cased, with underscores, for example
`activity_demographic_identifications.csv`), which is what the converter below reads. The table list and each table's
Snowflake schema come from `snowflake_extract_mapping.json`, the file the converter uses, so the two cannot drift apart:
the default is the 16 tables the converter converts by default; `--include <name>` / `--exclude <name>` work as in the
converter (`--idv` adds `id_proofing_inquiries`). Authentication is the `snow` CLI's own (it may open a browser for
SSO); the script never handles a password or token. Install and configure `snow` first.

**The files are real patient data** (names, emails, dates of birth, patient ids). They are kept outside the repository
(an `--output-dir` inside it is refused), the directory is created with mode 0700 and the files with 0600, and the
script prints table names, row counts, sizes and seconds only, never a value.

```
cd snowflake_load

# the environment is chosen on purpose: --connection and --database have no default, and both are echoed back first
python3 export_snowflake_extracts.py --connection <snow connection> --database <Snowflake database> --output-dir <dir outside the repo>

# cut every event table at the same moment (UTC), so the files are one consistent snapshot
python3 export_snowflake_extracts.py --connection <snow connection> --database <Snowflake database> --output-dir <dir> --until '2026-11-17 09:00:00'

# tables that are off by default, and keep going after a failed table
python3 export_snowflake_extracts.py --connection <snow connection> --database <Snowflake database> --output-dir <dir> --include consent_saves --keep-going
```

For `PS_DB_INTEGRATION` the command it runs per table is
`snow sql -c <connection> --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES --format csv -q "select * from PS_DB_INTEGRATION.BUSINESS.<TABLE>"`
(`PS_REFERENCE_DATA.LOCATIONS` for locations). `--role` and `--warehouse` can be changed; `--connection`, `--role`,
`--warehouse` and `--database` accept letters, digits and `_` only (the connection also `-`).

- **Why `--until`.** The tables are exported one after another, which can take hours, while events keep arriving.
  Without `--until` the files are not one snapshot. `--until` adds `where OCCURRED_AT <= '<timestamp>'` to every event
  table. It is not applied to `locations`, which has no `OCCURRED_AT`.
- **Safe writes.** Each file is written under a hidden temporary name and renamed only after `snow` exited 0, the output
  parses as CSV and its header has the columns the converter reads. A failed or empty export leaves no file. The run
  stops at the first failed table unless `--keep-going`; the exit code is non-zero if any table failed.
- **Verify.** After each export the script runs `select count(*)` (with the same `where`) and compares it with the data
  rows in the file, counted the way the converter reads it. A mismatch fails the table and shows both numbers and the
  difference. The count and the export are separate statements, so a table that is still receiving events can differ by
  a few rows; use `--until` for a deterministic comparison. `--no-verify` skips the count: faster, but a truncated export
  is no longer detected.
- **Resume.** A table whose file already exists and verifies (header and count) is skipped, so re-running after an
  interruption is cheap; `--force` exports everything again. A long export may outlive the `snow` session: re-authenticate
  (the next `snow` call opens the browser again) and run the same command.
- **Next step.** The run ends with the converter command for the exported files, for example
  `python3 convert_snowflake_extract.py --input-dir <dir>`; then follow the runbook below. Delete the CSVs when done.

## Loading the Snowflake extracts into Bronze

`convert_snowflake_extract.py` turns the event-level CSV extracts of the Snowflake dev tables into
`<bronze_table>__<Variant>.csv.gz` files, the layout `common/load_clickhouse.py` (shared with the synthetic-data feature) loads (the header is the Bronze column
names; columns without a source are left out and take their defaults). `load_snowflake_extract.py` converts and
loads them one table at a time and checks each table's row count and a fingerprint (see "The fingerprint check").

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
cd snowflake_load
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
rows the conversion wrote, then the fingerprint (below), and stops at the first mismatch or error. A table that already has rows is refused
(a rerun would load each row twice) unless `--allow-nonempty`. `--yes` is required for any insert.
The password comes from the environment only; the driver has no password option.

To run the pieces by hand: `python3 convert_snowflake_extract.py --input-dir <extracts> --output-dir <dir> --jobs 4` and
`python3 ../common/load_clickhouse.py --host $CH_HOST --user ps_dev_loader --database patient_secure --input-dir <dir> [--tables <table>]`
(password from `CH_PASSWORD_FILE` or `CH_PASSWORD`; HTTPS on 8443).

What is converted: the default tables only. `patient_audit_consent_saves` holds first names, last names and emails
and is excluded unless you pass `--include consent_saves` (a warning is printed). Also off, because no view reads
them: pre-demographics-update verifications, face identifications, verifications, analysis results and photos
(`--include <name>`). `configuration_audit` keeps only the `custom-settings` rows (`--all-config` keeps all). `data_import.csv` is not
converted. `--idv` converts `id_proofing_inquiries` into `icp_idv.idv_proofing_events_silver_mv` rows, which the
driver does not load (the table is owned by the IDV pipeline).

### The fingerprint check

The count cannot see a column that was converted wrongly, rows that were mangled or truncated, or a duplicated row
that offsets a missing one. So the converter also records, for every row it writes, from the raw CSV strings before
any conversion: the number of rows, the sum of `CRC32` of the event ids (`EVENT_ID`), the sum of `CRC32` of the
tenant ids, and the sum, minimum and maximum of the whole seconds of the event time (`OCCURRED_AT`, read as UTC, the
fraction dropped; it is parsed separately from the converter's own timestamp conversion). For `locations` it records the
count and the sums of `CRC32` of `TENANT_ID` and of `ID`. Rows the configuration filter drops are not counted, and the
fingerprints of the variant files that feed one table are added together. `CRC32` is the zlib checksum of the UTF-8
bytes; ClickHouse's `CRC32` gives the same value (the tests check this, including for non-ASCII and empty strings).

The driver reads the same figures from the table with one aggregate query (`SELECT count(), sum(CRC32(metadata_eventId)),
sum(CRC32(metadata_tenantId)), sum of the event seconds, min, max FROM patient_secure.<table>`) before loading it and
again after, and compares the difference with the expected fingerprint. The earliest and latest time are compared only
when the table was empty before; with `--allow-nonempty` the rows already there are subtracted out, so those loads are
checked too. The sums are UInt64 and Int64 values of whole seconds, which cannot overflow at the sizes here.

What it proves: the loaded table holds the same event ids, tenant ids and event times as the source files, with the
same number of rows. What it does not prove: that every other column (names, JSON, matches, the other timestamps) was
converted correctly, and a checksum sum can in principle collide, so it is strong evidence, not a proof, that the rows
are identical. It also does not check rows that were already in a table with `--allow-nonempty`.

`conversion-report.json` has a `fingerprint` object for each file (kind, count and the sums); `--reuse-converted` reads
them back and adds the files of a table together. A report written before this check existed has none and is refused:
convert again. `--dry-run` computes the expected fingerprint for its trial rows but cannot compare it; it runs the
before-load query on each target table so a missing SELECT shows up there (the user needs only SELECT, which the
grants above give).

Cost: the query scans the table once before and once after the load, reading three columns (two for `locations`) and
hashing the string ones. The before query on an empty table is instant. `patient_audit_events` is the biggest, about
25 million rows, so each of its two scans touches 25 million values per column; expect seconds to a few tens of seconds
on a normal ClickHouse server (an estimate: not measured on Cloud or on real data).

### When the fingerprint differs

The messages, none of which holds a row value or a checksum:
- `<table>: the conversion wrote N rows but patient_secure.<table> gained M ...` the count check, run first: rows
  are missing or extra.
- `<table>: the row count matched but the fingerprint of the loaded rows differs from the source files in: <list>.`
  The list names what differs: `event ids`, `tenant ids` (`location ids` for locations), `times` (the sum of seconds),
  `earliest time`, `latest time`. A changed id or tenant, a changed time, or a duplicated row offsetting a missing one
  each name the component that changed.
- `the user cannot run the fingerprint query on patient_secure.<table>`: grant SELECT on the table (a dry run finds this).
- `<file> has no fingerprint in the conversion report`: the report is from an older converter; convert again.

On a difference the table is loaded but wrong, and nothing after it was loaded. Do not rerun blindly. If the table was
empty before, an admin runs `TRUNCATE TABLE patient_secure.<table>`; if it held rows before (`--allow-nonempty`) an
admin must decide which rows to delete. Then find the cause (a stale or edited file in the work directory, a changed
extract, a converter bug) before loading again with `--tables <table>`.

### When a load fails

A failed table is partially loaded. The loader user cannot TRUNCATE, and a rerun would load the rows that
already arrived a second time, so never rerun blindly.
1. Read the driver's message: it names the table and, for a count mismatch, the numbers; for a fingerprint
   difference, the components (see "When the fingerprint differs").
2. An admin runs `TRUNCATE TABLE patient_secure.<table>;`
3. Rerun for that table only: `python3 load_snowflake_extract.py --work-dir <same dir> --reuse-converted --tables <table> --yes`,
   then the tables after it in one run: `--tables <failed table> <next table> ...` (finished tables are refused as non-empty).
4. A conversion error (the file, row and column are named, the value is shown as a mask) loads nothing; fix or
   report it, nothing needs cleaning. A mismatch can also mean the work directory held a stale file; use an empty one.
5. Loading with `common/load_clickhouse.py` directly: `--skip-inserts` applies to SQL files only, so for CSV the unit of
   resume is a whole table.

### Expected row counts

The plan printout (and `<work-dir>/conversion-report.json`) lists, per file, rows read, filtered and written. Rows written
per Bronze table is what `SELECT count() FROM patient_secure.<table>` must return after the load of an empty table;
the driver checks this. `rows_filtered` is nonzero only for `configuration_audit` (rows other than `custom-settings`).
Silver views dedup and filter by action type, so their counts are slightly lower than Bronze (a trial of 2,000
rows per table gave 9,999 of 10,000 in `patient_audit_events_silver` and 1,924 of 2,000 in `configuration_settings_silver`).

### Running this with Claude Code

A colleague can ask a Claude Code session in this directory (`snowflake_load/`) to run the load.

Environment contract: `CH_HOST`, `CH_USER=ps_dev_loader`, and `CH_PASSWORD_FILE` (preferred) or `CH_PASSWORD`, set in the
shell that starts Claude Code. Use `ps_dev_loader`, not `default`; the default admin is only for creating
that user once and for the clean-up. The assistant is not given the password in the conversation.

Prompt to give it:

```
Load the Snowflake extracts in <extract dir> into patient_secure on $CH_HOST, following the section
"Loading the Snowflake extracts into Bronze" of README.md in this directory. The connection is in CH_HOST, CH_USER and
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
