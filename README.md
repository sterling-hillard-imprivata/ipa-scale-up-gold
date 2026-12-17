# ipa-scale-up-gold

Two separate features share this repository. Each lives in its own folder and is run from inside it.

**Synthetic data generation (`synthetic/`).** Generates fake IPA (Patient Secure) events as SQL or CSV for the
ClickHouse Bronze tables, for load testing the Silver and Gold views at scale. It can draw from built-in distributions or
from an aggregate profile of the real Snowflake data (`snowflake_profile.json`, built by `profile_snowflake.py`;
the profile holds counts and rates only). `local_check.py` and `view_checks.py` run the views against generated data in a
local `clickhouse` binary; `cloud_check.py` runs read-only checks on a cloud instance. See `synthetic/README.md`.

**Snowflake extract loading (`snowflake_load/`).** `export_snowflake_extracts.py` exports the extract tables from Snowflake to CSV with the `snow` CLI (replacing the manual `snow sql` per table); the converter then turns the CSV extracts into
Bronze-shaped files and loads them into ClickHouse table by table, checking the counts. The scripts never create
tables. See `snowflake_load/README.md`, which also covers the loader user, failure handling and expected counts.

**Shared loader (`common/`).** `common/load_clickhouse.py` is the HTTPS CSV/SQL loader both features use, with its own
tests. `snowflake_load/load_snowflake_extract.py` imports and runs it; from `synthetic/` it is run as
`python3 ../common/load_clickhouse.py ...`.
CSV inserts send `input_format_csv_trim_whitespaces=0`, so a value keeps its leading and trailing spaces (ClickHouse
trims an unquoted field by default).

Scripts are plain scripts, not packages: `cd` into a folder and run them from there, for example
`cd synthetic && python3 generate_data.py --rows 2000 --output-dir /tmp/out` or
`cd snowflake_load && python3 load_snowflake_extract.py --input-dir <extracts> --dry-run`.

## Tests

```
./run_tests.sh                                   # all three folders and the README command check; fails if any fails
cd synthetic && python3 -m unittest discover     # one folder (likewise common, snowflake_load)
```

Python 3.10+, no packages. Some `snowflake_load` tests start a throwaway local ClickHouse in a container (docker, or
podman as `docker`, with the `clickhouse-with-goose` image) and are skipped without it. All fixtures are fabricated.

## Data safety

The Snowflake extracts and everything converted from them hold real patient data (names, emails, dates of birth,
patient ids). They never go in git, in a ticket or in a chat: keep them outside this repository, which the converter
enforces for its output directory, and delete converted files after the load. `.gitignore` covers `*.csv.gz` and the
converter's output at any depth. Tests use fabricated data only.

Other files here are project notes (`DATA-3644/`, `meeting-notes.html`).
