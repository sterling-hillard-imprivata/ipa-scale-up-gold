# Snowflake extract loading

Loads the event-level CSV extracts of the Snowflake dev tables into the ClickHouse Bronze tables. Run every command
below from inside this folder (`cd snowflake_load`); the tests run with `python3 -m unittest discover`. The HTTPS loader
it drives lives in `../common/load_clickhouse.py`. Synthetic data generation is a separate feature: see
`../synthetic/README.md`.

## Where the code lives

| file | what it does |
|---|---|
| `export_snowflake_extracts.py` | exports the tables from Snowflake to files |
| `convert_snowflake_extract.py` | turns the exported files into the Bronze tables' columns |
| `load_snowflake_extract.py` | the loader's command line and plain run; start here |
| `ch_access.py` | the ClickHouse connection from the environment, error text, row counts, schema check, fingerprint query |
| `conversion_report.py` | runs the converter and reads its report |
| `load_steps.py` | loads one table through `common/load_clickhouse.py` and checks its count and fingerprint |
| `overlap_load.py` | the event-time window, `--overlap skip` and `replace`, the delete |
| `raw_events_load.py` | `landing_events.csv` into `patient_secure.raw_events` |

## Exporting from Snowflake

`export_snowflake_extracts.py` replaces running `snow sql ... --format csv -q "select * from <table>" > <table>.csv` by
hand for each table. It writes one `<table>.csv` per table (the table name lower-cased, with underscores, for example
`activity_demographic_identifications.csv`), which is what the converter below reads. The table list and each table's
Snowflake schema come from `snowflake_extract_mapping.json`, the file the converter uses, so the two cannot drift apart:
the default is 24 tables (the 22 the converter converts by default, `id_proofing_inquiries` and `landing_events`); `--exclude <name>` leaves tables out (same names as the
converter) and `--no-idv` skips `id_proofing_inquiries`. `landing_events.csv` holds the rows of `LANDING.EVENTS` for the Kafka topics the gold views read, as the columns of the ClickHouse `patient_secure.raw_events` table (`kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `raw`; the topic list is in the mapping). It is export only: the converter does not read it; `--exclude landing_events` skips it. Authentication is the `snow` CLI's own (it may open a browser for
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

# leave a table out, and keep going after a failed table
python3 export_snowflake_extracts.py --connection <snow connection> --database <Snowflake database> --output-dir <dir> --exclude consent_saves --keep-going
```

For `PS_DB_INTEGRATION` the command it runs per table is
`snow sql -c <connection> --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES --format csv -q "select * from PS_DB_INTEGRATION.BUSINESS.<TABLE>"`
(`PS_REFERENCE_DATA.LOCATIONS` for locations, `LANDING.EVENTS` for landing events). `--role` and `--warehouse` can be changed; `--connection`, `--role`,
`--warehouse` and `--database` accept letters, digits and `_` only (the connection also `-`).

- **`--format csv|json`.** CSV is the default. `--format json` writes `<table>.json` (one JSON list of row objects, from
  `snow sql --format json`) and checks it the same way: it must parse, the rows must hold the columns the converter
  reads (an empty table has no rows to check), and the row count must match `count(*)`. The converter and loader read
  CSV only, so a JSON export prints no converter command. A JSON file is read whole into memory to be checked, so
  the largest tables need much more memory than CSV does.
- **Trying it on a sample.** `--table <name> ...` exports only the named tables (a table's file name without `.csv`,
  or a short name such as `consent_saves`); it cannot be combined with `--exclude`.
  `--limit N` exports at most N rows per table and checks the count against that cap. A `--limit` run is a sample: it
  prints a warning, writes `SAMPLE.txt` in the output directory, prints no converter command, and its directory can never
  be used for a full export (or the other way round). Use a new `--output-dir` for it. The rows are whichever ones
  Snowflake returns first, not a representative sample.
- **Why `--until`.** The tables are exported one after another, which can take hours, while events keep arriving.
  Without `--until` the files are not one snapshot. `--until` adds `where OCCURRED_AT <= '<timestamp>'` to every event
  table. It is not applied to `locations`, which has no `OCCURRED_AT`, and for `landing_events` it cuts on the Kafka
  `CreateTime` instead.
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

## Loading the landing events into `raw_events`

`landing_events.csv` (from the export above) holds the Kafka messages of the topics the gold views read, as the columns of
`patient_secure.raw_events`. A plain `load_snowflake_extract.py` run loads it as it is, without converting it, whenever the
file is in `--input-dir`; `--exclude landing_events` leaves it out, and `--tables raw_events` loads it on its own. It uses the
same connection (`CH_HOST`, `CH_USER`, `CH_PASSWORD_FILE`), `--dry-run`, `--yes` and `--allow-nonempty` as the Bronze
tables. The user needs `INSERT, SELECT` on `patient_secure.raw_events` and `SHOW COLUMNS` (or `SELECT`) so the column check
can read it.

```
python3 load_snowflake_extract.py --input-dir <export dir> --dry-run                         # every table in the export, sends nothing
python3 load_snowflake_extract.py --input-dir <export dir> --yes                             # the real load, raw_events last
python3 load_snowflake_extract.py --input-dir <export dir> --exclude landing_events --yes    # Bronze tables only
python3 load_snowflake_extract.py --input-dir <export dir> --tables raw_events --yes         # raw_events only
```

- **When it is loaded:** by default (no `--tables`) when the file is there. A run with `--tables` naming other tables, a
  `--overlap`/`--from`/`--until` run, and a `--limit` sample directory leave it out and print a line saying so.
- **When it is checked:** the file (header, rows per topic) and the server's table (columns, rows already there per topic)
  are checked first, before any conversion. The load comes last, after the Bronze tables.
- **Not an event table:** it has no event time, so it cannot be combined with `--overlap`, `--from` or `--until` (load it in a
  run of its own), and there is no fingerprint. `--limit-rows` and `--checks-up-to-extract-end` do not apply to it.
- **The check:** `raw_events` is a `ReplacingMergeTree` on (`kafka_topic`, `kafka_partition`, `kafka_offset`), so loading
  the same rows again leaves one row per message once ClickHouse has merged the parts. After the load the driver counts per
  topic with `FINAL`: a topic that was empty must hold exactly the file's rows, and a topic that already held rows at least
  the file's. A table that already holds rows for these topics needs `--allow-nonempty`, and a `--limit` sample directory
  (it holds `SAMPLE.txt`) needs `--allow-sample`.
- **Not yet checked against a real server:** that ClickHouse's `JSON` column takes the `raw` text unchanged.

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

# 1. preflight (tables, grants, schema check), a 1,000-row trial conversion, a parse of the trial files; sends nothing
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

**Schema check.** The preflight (every mode, `--dry-run` included, and before any conversion) also reads the columns
of each target table as the loader user (`system.columns`, the same statement `dump_bronze_schema.py` uses) and
compares them with `bronze_schema.json`, the file the converter writes against. A column the file has that the host
lacks, or has with another type, stops the run with exit status 1 before anything is converted or inserted. A column
only the host has is a one-line warning: the converter does not write it. Prints `schema check: <n> tables match
bronze_schema.json` when it passes. Loader users need nothing beyond `INSERT, SELECT` for it.

When a migration changes a Bronze table, regenerate `bronze_schema.json` with `dump_bronze_schema.py` and commit it
with the migration. The check then tells an operator when a host and this checkout disagree, in either direction.
The password comes from the environment only; the driver has no password option. Each line about a table starts
`[<position>/<tables>] <table>:` (for example `[4/7] activity_events: deleting 1,234,567 rows in the window as <user>`),
and shows counts and names only.

To run the pieces by hand: `python3 convert_snowflake_extract.py --input-dir <extracts> --output-dir <dir> --jobs 4` (add `--from`, `--until` and `--cuts-file` for an event-time window, see "Overlap with data already in ClickHouse") and
`python3 ../common/load_clickhouse.py --host $CH_HOST --user ps_dev_loader --database patient_secure --input-dir <dir> [--tables <table>]`
(password from `CH_PASSWORD_FILE` or `CH_PASSWORD`; HTTPS on 8443).

What is converted: the default tables only. `patient_audit_consent_saves` holds first names, last names and emails
and is excluded unless you pass `--include consent_saves` (a warning is printed). Also off, because no view reads
them: pre-demographics-update verifications, face identifications, verifications, analysis results and photos
(`--include <name>`). `configuration_audit` keeps only the `custom-settings` rows (`--all-config` keeps all). `data_import.csv` is not
converted. `--idv` converts `id_proofing_inquiries` into `icp_idv.idv_proofing_events_silver_mv` rows, which the
driver does not load (the table is owned by the IDV pipeline).

A row whose `ACTION_TYPE` is another variant than its file's (in the dev extract, a few configuration events
routed into the patient updates table) cannot be loaded into any Bronze variant. It is skipped, never converted,
counted in the report as `rows_other_variant` with a breakdown by `<action type>/<event name>`, and named in a
`WARNING` after the converter's table and under the driver's plan, so whoever maintains the Snowflake table can
be told. The order of the per-row tests is: the variant check, then the `custom-settings` rule, then the event-time
window; each row is counted in exactly one of written, other variant, filtered, outside the window. If more than 1%
of a file's rows are skipped this way the conversion fails instead (the extract looks wrong), and a row with an
empty `ACTION_TYPE` is always an error. Values keep their leading and trailing spaces through the conversion and the
load.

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

### Overlap with data already in ClickHouse

The target may already hold Bronze events (live, from Kafka) for a recent period while the extract holds the same
events and older ones. Loading the extract as is would duplicate the overlap (same event ids), and a Silver view could
pick the less complete converted row. Two modes handle it, chosen per run with `--overlap`; they live only in
`convert_snowflake_extract.py`, `load_snowflake_extract.py` and this README. The exporter (`export_snowflake_extracts.py`)
is unchanged. Without `--overlap`, `--from` and `--until` the driver behaves exactly as described above (a table that
already has rows is refused).

**The window.** `[from, until]`, both ends inclusive, on the event time (`OCCURRED_AT` in the extract,
`metadata_occurredAt` in ClickHouse, UTC), compared at millisecond precision: a row is inside when
`from_ms <= t_ms <= until_ms`. `--from` and `--until` are whole-second timestamps `'YYYY-MM-DD HH:MM:SS'`, validated
with the same strict pattern as the exporter's `--until`, which `until` normally repeats (the exporter's
`where OCCURRED_AT <= 'ts'`). The loader does not read the exporter's settings; type the same value. A row at
`from - 1 ms` or `until + 1 ms` is outside. `locations` has no event time and is not part of any window: it follows the
old rule (refused when it already has rows, unless `--allow-nonempty`). To load events without it, leave it out with
`--exclude locations` or name the event tables in `--tables`; to bring it in on a server that already has locations, use
a staging table (load into a new empty table, then `INSERT ... SELECT` the missing rows) rather than `--allow-nonempty`.

In a window mode a table passes the preflight when it holds no rows inside the window it is about to receive; rows
outside are allowed. The converter takes the same options (`--from`, `--until`, and `--cuts-file`, a JSON object of
Bronze table to `'YYYY-MM-DD HH:MM:SS.mmm'` meaning "only rows strictly before this time"); rows it leaves out are counted
in `rows_outside_window` of `conversion-report.json` (apart from `rows_filtered`, the configuration filter), the window
and the cut used are recorded per file, and the fingerprint covers exactly the rows written. The driver refuses
`--reuse-converted` files made for a different window (or for none).

#### Choosing

| | `--overlap skip` | `--overlap replace` |
|---|---|---|
| What it does | Imports only the Snowflake rows strictly older than the earliest event ClickHouse already holds, per table | Deletes the window's rows in ClickHouse, then loads the extract's rows for the window |
| Deletes anything | No | Yes, no undo |
| Users | the loader user | the loader user and a separate delete user |
| Use it when | ClickHouse's live rows should win and the extract fills in the past | the extract is the better copy of the window (the converted row is more complete than the live one) |
| `--from`/`--until` | optional (they narrow the import) | both required |

#### skip

```
cd snowflake_load
export CH_HOST=<host>  CH_USER=ps_dev_loader
export CH_PASSWORD_FILE=<path of a file holding the password>

# 1. dry run: prints, per table, the cut (the earliest event ClickHouse holds, a timestamp, no row values), the
#    Snowflake rows that would be imported and the rows left out; sends nothing
python3 load_snowflake_extract.py --input-dir <extracts> --overlap skip --until '<exporter until>' --dry-run

# 2. the real run (add --reuse-converted --work-dir <dir> after a first run without --yes to skip converting again)
python3 load_snowflake_extract.py --input-dir <extracts> --work-dir <empty dir outside the repo> --overlap skip --until '<exporter until>' --yes
```

The preflight runs before the conversion because the cuts come from ClickHouse: per event table
`min(metadata_occurredAt)`, and no cut for an empty table. In window modes `--dry-run` converts the whole extract into a
temporary directory (deleted when it ends) so that the counts are the real ones; `--limit-rows` makes them a trial's.
`--reuse-converted` refuses when a table's earliest ClickHouse event is now older than the cut recorded in the report (or
the table was empty then and holds rows now): convert again. A table with no row to import is skipped.

If a skip load fails partway, the table holds some of the rows. The driver leaves `skip-load-in-progress.json` in the work
directory and refuses to run again while it exists, because a new run would derive a new, older cut from the partial rows
and silently skip what was not yet loaded. Recovery, with the message the driver prints: an admin removes the rows the
run added, `ALTER TABLE patient_secure.<table> DELETE WHERE metadata_occurredAt < <cut in ms>` (nothing older than the
cut was in the table before the run), or `TRUNCATE TABLE` when the table was empty before; then deletes the marker file
and runs again with `--tables <table> ...`.

#### replace

The loader user (INSERT, SELECT) must never get delete rights, so the delete uses a separate user. An admin creates it
for the run and drops it afterwards:

```sql
CREATE USER ps_dev_deleter IDENTIFIED WITH sha256_password BY '<generated password>' VALID UNTIL '<a day out>';
GRANT ALTER DELETE ON patient_secure.patient_audit_events      TO ps_dev_deleter;
GRANT ALTER DELETE ON patient_secure.activity_events           TO ps_dev_deleter;
GRANT ALTER DELETE ON patient_secure.data_import_events        TO ps_dev_deleter;
GRANT ALTER DELETE ON patient_secure.face_biometric_events     TO ps_dev_deleter;
GRANT ALTER DELETE ON patient_secure.configuration_audit_events TO ps_dev_deleter;
GRANT ALTER DELETE ON patient_secure.hl7_outbound_events       TO ps_dev_deleter;
-- afterwards:  DROP USER ps_dev_deleter;   (and DROP USER ps_dev_loader;)
```

Checked on ClickHouse 26.8 in the local container: `ALTER DELETE` on the table is the only privilege the delete needs.
`SELECT` is not needed, so it is not granted (the delete user cannot read patient data); the user cannot INSERT, cannot
read, cannot delete from any other table, and the loader user is denied both `ALTER TABLE ... DELETE` and the lightweight
`DELETE FROM` with `ACCESS_DENIED`.

The delete user comes from its own variables, handled like the loader's: never on a command line, never printed, the file
wins over the variable, and an error names which source was used without showing it. `CH_DELETE_USER` must differ from
`CH_USER`.

```
export CH_DELETE_USER=ps_dev_deleter
export CH_DELETE_PASSWORD_FILE=<path of a file holding the delete user's password>     # or CH_DELETE_PASSWORD

# 1. dry run, no --delete: converts, and prints per event table the window, the host and database, the number of
#    ClickHouse rows in the window (a count) and the Snowflake rows that would replace them; deletes and loads
#    nothing; prints the exact command for step 2
python3 load_snowflake_extract.py --input-dir <extracts> --work-dir <empty dir outside the repo> --overlap replace --from '<from>' --until '<until>'

# 2. only after the counts have been read and confirmed, and after confirming a backup of the dev host exists:
#    the same command plus --delete (the go-ahead for the whole run, the delete and the load; no --yes)
python3 load_snowflake_extract.py --work-dir <same dir> --reuse-converted --overlap replace --from '<from>' --until '<until>' --delete
```

**There is no undo.** Confirm a backup of the target (the dev host) before step 2. `--delete` is the only go-ahead the
run asks for, so adding it is the decision: read the counts of step 1 first. It also needs the delete user's variables
in the environment (without them nothing is read or deleted) and cannot be combined with `--dry-run` or
`--limit-rows`. `--yes` is accepted but not needed in a replace. A window
with from later than until, or an until in the future (events are still arriving), is refused. A time window deletes
every tenant's rows in it, not only the tenants in the extract.

What the run does: the preflight, the conversion (so the replacement exists), then per table in the usual order: the
delete as the delete user, `ALTER TABLE patient_secure.<table> DELETE WHERE metadata_occurredAt >= <from_ms> AND
metadata_occurredAt <= <until_ms> SETTINGS mutations_sync = 2`; a check as the loader user that nothing is left in the
window (it stops if any is); the load of the window's rows; the count check and the fingerprint (the difference before
and after, so older rows kept in the table do not matter; the earliest and latest time are compared only if the table
was empty before). Before the first delete it checks that the delete user holds `ALTER DELETE` on every table (`CHECK
GRANT`). Only the six event tables are ever deleted from; the table name comes from a fixed list.

Safeguards: a table whose replacement has no row in the window while ClickHouse has rows there is refused for the whole
run before anything is deleted (a wrong window or the wrong files), unless `--allow-empty-replacement`. When the rows to
delete are more than twice the rows that replace them, a warning is printed in the dry run and again in the run; the run
continues only because `--delete` was given after the dry run.

#### When a replace fails

The delete is idempotent, so a failed table is recovered by running the same command again for that table (the delete
repeats, then the window is loaded again): add `--tables <table> [<next tables>]`, and leave out `--reuse-converted` unless
the files are still right. Nothing needs an admin, except a missing privilege. If a table is stopped by "rows are still
inside the window after the delete", wait for the mutation (`SELECT * FROM system.mutations WHERE NOT is_done`) and run the
command again.

#### Failure recovery in short

- skip: partial rows, marker file; an admin deletes `metadata_occurredAt < <cut>` (or truncates), removes the marker, reruns.
- replace: run the same command again for the table.
- the default load: unchanged ("When a load fails").

### Troubleshooting

Every error the driver and the converter raise names what failed and where, and never shows a row value, a
secret or a checksum: a ClickHouse error is shown as its code, its name and a mask of its text. The driver ends
with exit status 1 and `ERROR: <message>` on stderr for any refusal or failure, and with status 2 for a wrong
command line (an unknown option, a value of the wrong type); the converter uses the same two codes. The module
docstrings of `load_snowflake_extract.py` and `convert_snowflake_extract.py` list the exit codes and where each
exception is raised. While loading, every line about a table starts `[<position>/<tables>] <table>:`, so the
terminal always shows which table of how many is in progress and which check it is at.

Quoted messages below are shortened; `<...>` stands for a name, path or count. Never paste a message that quotes a
row value; the driver does not print one.

**Connecting and logging in**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `set CH_HOST and CH_USER in the environment` | The variables are not exported in this shell. | `export CH_HOST=<host> CH_USER=<user>` in the shell that runs the command. |
| `set CH_PASSWORD_FILE (a file holding the password) or CH_PASSWORD in the environment` | Neither password source is set. | Export one of them; the file is preferred. |
| `cannot read CH_PASSWORD_FILE: No such file or directory; fix the path in CH_PASSWORD_FILE, or unset it to use CH_PASSWORD` (the same for `CH_DELETE_PASSWORD_FILE`) | The path is wrong, the file was removed, or you cannot read it. | Check the path and permissions of the file named by the variable. Do not print the file. |
| `CH_PASSWORD is set as well and is ignored: CH_PASSWORD_FILE wins`, then `AUTHENTICATION_FAILED` | A stale `CH_PASSWORD_FILE` from an earlier session holds an old password and silently beats the corrected `CH_PASSWORD`. The file always wins. | `unset CH_PASSWORD_FILE` (or point it at the new file), then rerun. `env \| grep -c CH_PASSWORD_FILE` tells you whether it is set without showing it. |
| `ClickHouse error 516 (AUTHENTICATION_FAILED); message shape ...` | The password is wrong or was rotated, the user does not exist (or was dropped after an earlier load), or the user's `VALID UNTIL` has passed. | Ask an admin to check the user exists and has not expired. Check which password source won (see the row above). The password is never shown, so compare through the admin, not the log. |
| `connection to <host> failed: [Errno 104] Connection reset by peer (the request may or may not have been applied)` | The server's IP allowlist does not include the address you connect from (a managed server resets or drops other addresses), or a VPN or proxy is in the way. | Ask an admin whether your current public address is on the allowlist. Try from the network that has access. |
| `connection to <host> failed: [SSL: UNEXPECTED_EOF_WHILE_READING]` (or another `SSL` or `TLS` reason) | A network path that interrupts the TLS handshake, a proxy that inspects TLS, or plain HTTP spoken to an HTTPS port or the reverse. | Check `--port` (8443 is HTTPS) and that you did not give `--no-secure` for an HTTPS server. Try another network. The shared loader already allows legacy renegotiation. |
| `no answer from <host> within 120s (the request may or may not have been applied)` | The server dropped the packets (an allowlist that drops instead of resetting), the network is down, or a query ran longer than the request timeout. | Check the allowlist and the network first. After a timeout in the middle of a load, do not rerun: count the table's rows and follow "When a load fails". The delete connection waits up to an hour. |
| `unexpected answer to SELECT version(), currentUser(); is CH_HOST a ClickHouse server and --port its HTTP(S) port?` | The host answered, but not like ClickHouse: a proxy, a login page, or the wrong port. | Check `CH_HOST` and `--port`. |
| `table patient_secure.<table> does not exist; apply the migrations first (see Prerequisites ...)` | The Bronze migrations are not applied on this server. | An admin applies them; see Prerequisites. |
| `user <user> cannot SELECT from patient_secure.<table>; an admin must grant INSERT, SELECT on it` | The loader user lacks the grant on that table. | Compare the user's grants with the list in Prerequisites. |
| `the user cannot run the fingerprint query on patient_secure.<table>; an admin must grant SELECT on the table` (`ACCESS_DENIED` on the aggregate query) | The user can count the rows but not read the columns the fingerprint needs (a column-level grant, or `INSERT` without `SELECT`). A dry run finds this. | The admin grants `SELECT` on the whole table. |
| `the server's tables do not match bronze_schema.json ... patient_secure.<table> (<n> column(s)): <column>: server missing, file <type>; ...; and <m> more ... Nothing was converted or loaded.` | The host's table lacks a column this checkout writes, or holds it with another type: the host was built from older or different migrations than this checkout. The message lists up to 10 columns per table with the host's type and the file's type. | An admin applies the migrations of this repository's checkout to the host. If this checkout is older than the host, regenerate the schema with `dump_bronze_schema.py` from the host's migrations and convert again. |
| `WARNING: patient_secure.<table> has <n> column(s) bronze_schema.json does not know (<up to 5 names>)` | The host is newer than this checkout (a migration added columns). Not an error: the converter does not write them and they take their defaults. | Nothing to do for the load. Pull the newer migrations and regenerate `bronze_schema.json` when the converter should write them. |
| `user <user> cannot read the columns of patient_secure.<table> from system.columns ...; ask an admin to grant SHOW COLUMNS (or SELECT, which includes it) on patient_secure.<table>` | The server lists a table's columns only to a user with some access to it; this user has none that covers the table's columns. | An admin grants `SHOW COLUMNS` (or `SELECT`) on the table to the loader user. |
| `bronze_schema.json has no entry for patient_secure.<table>` or `cannot read .../bronze_schema.json` | The schema file is stale (a table was added) or damaged. | Regenerate it with `dump_bronze_schema.py`, or restore it from git. |
| `cannot read the row count of ...`, `cannot read the fingerprint of ...`, `unexpected answer to the fingerprint query ...`, `unexpected answer to the earliest-event query ...` | The server refused or answered oddly; the text after the colon is the ClickHouse error code and name. | Look the code up in the ClickHouse error list. For `unexpected answer ...` check the target is the Bronze table the message names. |

**Options and settings (nothing was read or sent)**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `--input-dir is required unless --reuse-converted is given` | A run that converts has no extract directory. | Give `--input-dir`, or `--reuse-converted` with the `--work-dir` of an earlier conversion. |
| `usage: ...` and exit status 2, or `--password` unknown | An option does not exist. The driver deliberately has no password option. | Read `--help`. Put the password in `CH_PASSWORD_FILE`. |
| `--from must look like 'YYYY-MM-DD HH:MM:SS' (UTC)`, `--until must look like ...`, `... is not a real date and time`, `--from is later than --until` | The window text has another shape (a `T`, a fraction, a date only), is impossible, or is reversed. The message never repeats your text. | Write whole-second timestamps exactly as `2026-11-01 00:00:00`. |
| `--delete is only for --overlap replace` (also `--allow-empty-replacement`) | A replace-only flag was given with `--overlap skip` or with no overlap. | Add `--overlap replace`, or remove the flag. |
| `--overlap replace needs both --from and --until` | A replace window has an open end. | Give both. |
| `--until is in the future; ...` | Events are still arriving in that window, so a delete would remove rows the extract cannot hold. | Use an `--until` that has passed, normally the exporter's. |
| `--delete cannot be combined with --dry-run or --limit-rows` | A dry run and a trial never delete. | Leave those flags out of the delete run. |
| `set CH_DELETE_USER in the environment ...`, `CH_DELETE_USER is the same as CH_USER ...`, or `set CH_DELETE_PASSWORD_FILE ...` | `--delete` was given without a configured delete user, or the delete user is the loader user. The loader user must never hold delete rights. Nothing was read or deleted. | Export the delete user and its password file; they must differ from the loader's. |
| `--overlap replace deletes only from [...]; [...] would be converted as well` | A table outside the six event tables is selected (for example `--include photo_events`). | Leave it out with `--exclude`, or name the event tables in `--tables`. |
| `--tables names [...], which are not converted; converted: [...]` | A name is misspelled, or the table is not in the default list (every table in the mapping is on today). | Use a name from the list, or add `--include <name>` if a table has been switched off in the mapping. |

**Converting**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `the conversion failed (see its message above); nothing was loaded` | The converter stopped. Its own `ERROR: ...` line is just above. | Read that line. The cases below are the usual ones. Nothing needs cleaning. |
| `<path> not found; the extract directory lacks <source>.csv (use --exclude <source> to skip it)` | The extract directory does not hold a file the run needs. | Check `--input-dir`, or exclude the table. |
| `<source>: required column <COLUMN> is missing from the header; re-export the extract with that column` | The extract was exported with another column set. | Re-export it. |
| `<source> row <n>: <column> -> Bronze <name> (<Type>): <reason>; value shape ...` | One cell cannot be converted. The shape is a mask (`a` for letters, `9` for digits). | Open the source file at that row and column on a trusted machine; do not paste the value. |
| `WARNING: rows skipped because their ACTION_TYPE is not the variant of the file ...` followed by `<file>: <n> rows skipped: <action type>/<event name>=<count>` | Rows of another kind sit in this Snowflake table (the labels say which). They are not converted, loaded or counted, and nothing else is affected. | Tell whoever maintains the Snowflake table. Nothing needs cleaning. |
| `<source>: <n> of <m> rows have an ACTION_TYPE other than '<variant>' (...), more than the 1% allowed. The extract looks wrong ...` | A large share of the file is not this table's kind of row: the wrong table, a bad export or a routing fault. No file was written for it. | Check the Snowflake table and the export before converting again. |
| `<source> row <n>: ACTION_TYPE is empty, so the row cannot be assigned to a variant` | The row cannot be classified, so it is neither converted nor skipped. | Fix or re-export that row. |
| `<source> row <n>: OCCURRED_AT is not an ISO timestamp, value shape ...` | The event time cannot be read, so the window cannot decide whether to keep the row. | Fix or re-export that row. |
| `<source>: the file is not valid UTF-8 near byte <n>` or `not parseable as CSV after row <n>` | The file was damaged, truncated or exported in another encoding. | Re-export it. |
| `<path> is empty (no header row); re-export it` | A zero-byte file, often an interrupted export. | Re-export it. |
| `unknown table name(s) [...]` | A misspelled `--include` or `--exclude` name. | Use a name from the list in the message. |
| `--output-dir is inside the repository; ...` (exit status 2) | The converted files hold real patient data and must stay outside git. | Use a directory outside the repository. |
| `cannot read the cuts file <path>: ...`, `the cut for <table> must be a string like ...` | A hand-written cuts file is malformed. The driver writes a correct one itself. | Fix the file, or let the driver derive the cuts. |

**The plan and refusals (nothing was loaded)**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `<table> (<n> rows) ... already hold rows. Loading again would duplicate them ...` | A table already holds rows: from an earlier complete load, or a load that failed partway. | If an earlier load failed, an admin truncates it first (see "When a load fails"). Do not reach for `--allow-nonempty`: the loader only appends, so the extract's rows are added on top of the old ones, a rerun of the same files doubles every row, and the check only compares the gain, so it cannot tell a duplicate from a new row. Use `--overlap skip` or `replace` when the overlap is the reason. |
| `locations (<n> rows) already holds rows. It has no event time, so the window does not apply ...` | Locations cannot be windowed, so loading it again duplicates it. | `--exclude locations`, or `--tables` with the event tables. |
| `<table> (<n> rows inside the window) already holds rows in the window it would receive ...` | A window load found live rows in the window. | Use `--overlap skip` (keep ClickHouse's rows) or `replace` (delete them first). |
| `this sends real patient data to the server above. Read the plan, then rerun with --yes ...` | `--yes` is missing. This is the normal stop after the plan. | Read the plan, then add `--yes` (and `--reuse-converted` to skip converting again). |
| `<table>: the extract holds no row in the window to replace what ClickHouse has there ... Nothing was deleted.` | A wrong window or the wrong files: the replace would only delete. | Check `--from`, `--until` and `--input-dir`. If deleting without a replacement is really meant, add `--allow-empty-replacement`. |
| `WARNING: <table>: <n> rows would be deleted but only <m> replace them (more than 2x)` | The window is wider than the extract covers, or the files are small. Only a warning. | Check the window and the files before `--delete`. |
| `<dir>/skip-load-in-progress.json exists: an earlier skip load did not finish ...` | The marker the failed skip load left (see "skip" above). | An admin cleans the table as the earlier message said; then delete the marker file and run again. |

**Reusing converted files (`--reuse-converted`)**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `cannot read <dir>/conversion-report.json: ...; convert first (leave out --reuse-converted)` | The work directory has no report, or it is damaged. | Use the `--work-dir` of the conversion, or convert again. |
| `the converted files in <dir> were made for <window>, not the requested window (...)` or `... for an event-time window or with skip cuts; give the same --from, --until and --overlap` | A stale or different report: the files were made for another window or mode. | Give the same options as the conversion, or convert again. |
| `<file> was converted with a skip cut; convert again ... or use --overlap skip` | Files made for skip, reused for another mode. | Convert again. |
| `<table>: it was empty when the files were converted and holds rows now; the converted rows may duplicate them` | Rows arrived after the conversion. | Convert again. |
| `<table>: the earliest event in ClickHouse is now older than the cut the conversion used (<time>) ...` | Rows arrived or were loaded since, so the recorded cut is stale. | Convert again. |
| `<file> has no fingerprint in the conversion report` or `the fingerprint of <file> ... is unreadable` | The report is from an older converter. | Convert again. |
| `<dir> holds converted files that this conversion did not write ([...]); ...` | A file from an earlier run is in the work directory and the loader would load it. | Use an empty `--work-dir`. |
| `[...] were selected but the conversion wrote no file for them` | The reused or new conversion does not hold a table the run needs. | Check `--include`, `--exclude` and `--tables`. |

**Deleting and loading (a table may be partly changed; the message says what to do)**

| Symptom | Likely cause | What to check or do |
|---|---|---|
| `the delete user <user> lacks ALTER DELETE on patient_secure.<table>` or `may not ALTER DELETE` | The grant is missing. The check runs before the first delete, so nothing was deleted. | An admin grants `ALTER DELETE` on the table to the delete user. |
| `the delete on patient_secure.<table> failed: ...` | The server rejected the delete or the connection dropped. A delete is a background mutation, so a timeout does not say whether it ran. | Run the same command again for the table; the delete can be repeated. If it timed out, look at `SELECT * FROM system.mutations WHERE NOT is_done`. |
| `<table>: <n> rows are still inside the window after the delete. Stopped; nothing was loaded for this table.` | The delete did not finish or did not remove everything. Loading now would duplicate what is left. | Wait for the mutation (`system.mutations`), then run the same command again for the table. |
| `loading <table> failed partway: ...` | The loader stopped: network, permission, or a parse error in the converted file. The table may hold some rows. | Follow the advice in the message: in the default and skip modes an admin cleans the table first, in replace mode the same command heals it. |
| `<table>: the conversion wrote <n> rows but patient_secure.<table> gained <m> ...` | A count mismatch: rows are missing or extra. Causes: an interrupted load, a stale or edited file in the work directory, or another process writing to the same table while it loaded. | Do not rerun blindly. Follow the advice in the message. A table that held rows before must not be truncated: an admin decides which rows to delete. |
| `<table>: the row count matched but the fingerprint of the loaded rows differs from the source files in: event ids` | The loaded event ids are not those of the files: an altered or duplicated row offset by a missing one, or a different file. | Do not rerun. Find the cause (a stale or edited file, a changed extract, a converter bug) before cleaning and loading again. |
| `... differs ... in: tenant ids` (or `location ids`) | The tenant ids (or location ids) of the loaded rows differ from the files. | Same as above. |
| `... differs ... in: times` | The sum of the event times, in whole seconds, differs: a time shifted, or read in another time zone. | Same as above. |
| `... differs ... in: earliest time` / `latest time` | The extremes differ. Compared only when the table was empty before the load, so a single wrong time shows here and in `times`. | Same as above. |

What the fingerprint can and cannot tell you is in "The fingerprint check". A matching fingerprint is strong evidence, not proof, and says nothing about the other columns.

### Expected row counts

The plan printout (and `<work-dir>/conversion-report.json`) lists, per file, rows read, filtered and written. Rows written
per Bronze table is what `SELECT count() FROM patient_secure.<table>` must return after the load of an empty table;
the driver checks this. `rows_filtered` is nonzero only for `configuration_audit` (rows other than `custom-settings`).
Rows skipped as another variant (`rows_other_variant`, see "What is converted") are not in the counts and not in the
fingerprint.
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
my explicit go before running anything with --yes or --delete. Load table by table and verify the counts. Report counts only.
```

Rules the assistant follows:
- Never print, echo, log or paste the password, and never put it on a command line. Never print, quote or summarize any
  real value (names, emails, dates of birth, patient ids, row contents), not from the extracts, the converted files or
  ClickHouse error text; report counts, table names, file names and column names only.
- Run the `--dry-run` preflight first. Read the plan back and get the colleague's explicit go before any `--yes`.
- Load one table at a time and check each count against the conversion. At the first error or mismatch stop, report
  the message, and do not rerun: the table is partially loaded and an admin must TRUNCATE it (see "When a load fails").
- Do not use `--allow-nonempty`, or `--allow-empty-replacement` unless the colleague asks for it
  explicitly. Consent saves is loaded by default like every other table; it holds names and emails, so it is real
  patient data to handle as the rest is.
- Never run a delete (`--overlap replace --delete`) without the colleague's explicit go given after reading back the
  dry-run counts (per table: rows in ClickHouse in the window and the rows that replace them) and the window. Run the
  dry run first, add `--delete` only to the command the dry run printed, and use the delete user's variables only for
  that run. Ask the colleague to confirm the backup. `--delete` is the go-ahead for the whole run, so the colleague's
  go comes before it, not after.
- Never put a password anywhere: not in a command line, a file in the repository, a script, a commit, a message or the
  conversation, for the loader user or the delete user. Only the environment (or a password file outside the repository).
- Do not commit anything, and keep the work directory outside the repository.
- At the end, report the final counts and remind the colleague to `DROP USER ps_dev_loader` (and `ps_dev_deleter` after a
  replace; the admin) and to delete the converted files in the work directory.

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
