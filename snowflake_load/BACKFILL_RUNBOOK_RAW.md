# Raw events backfill: Snowflake `LANDING.EVENTS` to ClickHouse `ipa.raw_events`

Backfills `ipa.raw_events` from `PS_DB_DEV.LANDING.EVENTS`, one Kafka topic
(and, for large topics, one date range) at a time.
Run every command in a normal terminal.
The options are described in `README.md`.

**The exported files hold real patient data.** Keep them outside the repository,
never paste a row anywhere, and delete them after the load.

## 1. Snowflake connection (once)

```bash
snow connection list
snow connection add --connection-name astra_dev --account qr66156-astra_dev \
  --user <your Snowflake login> --authenticator externalbrowser    # press Enter at every prompt
snow connection test -c astra_dev                                  # opens a browser to sign in
```

## 2. Count the source

Per topic:

```bash
snow sql -c astra_dev --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES -q "
select RECORD_METADATA:topic::string as topic, count(*) as row_count,
       min(to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3)) as first_event,
       max(to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3)) as last_event
from PS_DB_DEV.LANDING.EVENTS group by 1 order by 2 desc"
```

Per month, for a topic you plan to split into date ranges:

```bash
snow sql -c astra_dev --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES -q "
select to_char(to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3), 'YYYY-MM') as month, count(*) as row_count
from PS_DB_DEV.LANDING.EVENTS
where RECORD_METADATA:topic::string = 'astra-ps-patient-audit-events-v2'
group by 1 order by 1"
```

## 3. Count the target

```sql
select kafka_topic, min(kafka_timestamp), max(kafka_timestamp), count()
from ipa.raw_events final
group by kafka_topic order by kafka_topic;
```

Keep the result:
it is the state before the backfill.
The export cutoff (`--until`) must be later than the earliest live row of every
topic, so that the backfill and the connector overlap.
For dev, the live rows start on 2026-12-17, so the cutoff is `2026-12-18
00:00:00` (UTC).

## 4. Confirm both sides hold the same messages (once, before any load)

Rows are deduplicated on topic, partition and offset. If the offsets came from different Kafka clusters, backfilled rows
would replace different live messages. This also shows whether the connector missed anything after the cutoff, which
the backfill would not fill. Run both over the same closed window: every topic and partition should have the same count,
lowest and highest offset.

```sql
-- ClickHouse
select kafka_topic, kafka_partition, count(), min(kafka_offset), max(kafka_offset)
from ipa.raw_events final
where kafka_timestamp >= '2026-12-18 00:00:00' and kafka_timestamp < '2026-12-27 00:00:00'
group by kafka_topic, kafka_partition order by kafka_topic, kafka_partition;
```

```bash
snow sql -c astra_dev --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES -q "
select RECORD_METADATA:topic::string as topic, RECORD_METADATA:partition::int as p, count(*),
       min(RECORD_METADATA:offset::bigint), max(RECORD_METADATA:offset::bigint)
from PS_DB_DEV.LANDING.EVENTS
where to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3) >= '2026-12-18'
  and to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3) <  '2026-12-27'
group by 1, 2 order by 1, 2"
```

Snowflake also lists the topics the connector does not load; ignore those.

## 5. ClickHouse loader user (once)

An admin runs:

```sql
CREATE USER ps_raw_backfill_loader IDENTIFIED WITH sha256_password BY '<generated password>' VALID UNTIL '<a few days out>';
GRANT INSERT, SELECT ON ipa.raw_events TO ps_raw_backfill_loader;
```

Also add your public IP to the service's allowlist if it has one.
Then, in the shell that will load:

```bash
export CH_HOST=<ClickHouse host>
export CH_USER=ps_raw_backfill_loader
export CH_PASSWORD_FILE=/data/data-tmp/snowflake/.ch_pw_raw
export TMPDIR=/data/data-tmp/snowflake/tmp    # the loader writes compressed copies here, not to /tmp
mkdir -p "$TMPDIR"
(umask 077; read -rs "pw?Password: "; printf '%s\n' "$pw" > "$CH_PASSWORD_FILE")    # zsh
curl -sS -m 10 https://$CH_HOST:8443/ping                                          # expect "Ok."
```

## 6. Export and load, one topic at a time

Smallest first, so problems show up cheaply:

| Order | Topic | Rows in Snowflake, all dates (2026-12-27) |
| --- | --- | --- |
| 1 | `astra-pa-data-import-events` | 50,117 |
| 2 | `astra-ps-configuration-audit-events` | 487,426 |
| 3 | `astra-ps-activity-events` | 499,519 |
| 4 | `astra-ps-photo-events-v2` | 597,344 |
| 5 | `astra-ps-face-biometric-events-v2` | 3,338,612 |
| 6 | `astra-ps-outbound-events` | 8,360,689 |
| 7 | `astra-ps-patient-audit-events-v2` | 27,708,625 (in date ranges, step 7) |

Optional, not loaded by the live connector:
`id-proofing-events-v2` (177,304), `astra-ps-face-biometric-events` (199,556),
`astra-ps-patient-audit-events` (100,940), `id-proofing-events` (865),
`astra-ps-face-authentication-events` (29,142),
`astra-ps-face-enrollment-events` (8,358), `astra-ps-face-analysis-events`
(2,073).

Change `TOPIC` and repeat for each:

```bash
cd ~/dev/_archive/ipa-scale-up-gold/snowflake_load
TOPIC=astra-pa-data-import-events
UNTIL='2026-12-18 00:00:00'
DIR=/data/data-tmp/snowflake/landing_dev/$TOPIC

# export; the script compares the file's rows with Snowflake's count(*) and fails on a difference
python3 export_snowflake_extracts.py --connection astra_dev --database PS_DB_DEV \
  --output-dir $DIR --table landing_events --topics $TOPIC --until "$UNTIL"

# dry run, then load. --allow-nonempty: the connector's rows are already in the table
python3 load_snowflake_extract.py --input-dir $DIR --tables raw_events --raw-database ipa --allow-nonempty --dry-run
python3 load_snowflake_extract.py --input-dir $DIR --tables raw_events --raw-database ipa --allow-nonempty --yes
```

**Check the count.** Snowflake can hold a message more than once, and the table keeps one row per topic, partition
and offset. So compare with the "messages in the file" figure the loader printed, not with the export's row count:

```sql
select count() from ipa.raw_events final
where kafka_topic = 'astra-pa-data-import-events' and kafka_timestamp <= '2026-12-18 00:00:00';
```

**After the first topic only**, check that backfilled and live rows have the
same JSON paths (this prints path names, no values).
Stop if the two sides differ in more than a few optional fields.

```sql
select path, countIf(kafka_timestamp < '2026-12-17') as backfilled, countIf(kafka_timestamp >= '2026-12-18') as live
from ipa.raw_events final
array join JSONAllPaths(raw) as path
where kafka_topic = 'astra-pa-data-import-events'
group by path order by path;
```

A failed load can be run again as it is:
copies of one message merge into one row.

## 7. Patient audit, in date ranges

The ranges follow the monthly counts of 2026-12-27. Use one range's end as the next one's start; a row on a shared
boundary is deduplicated.

| Range | `--from` | `--until` | Rows, about |
|---|---|---|---|
| a | (none) | `2026-01-01 00:00:00` | 2.4 million |
| b | `2026-01-01 00:00:00` | `2026-04-01 00:00:00` | 4.5 million |
| c | `2026-04-01 00:00:00` | `2026-06-01 00:00:00` | 5.3 million |
| d | `2026-06-01 00:00:00` | `2026-08-01 00:00:00` | 4.8 million |
| e | `2026-08-01 00:00:00` | `2026-10-01 00:00:00` | 3.9 million |
| f | `2026-10-01 00:00:00` | `2026-12-18 00:00:00` | 6 million |

```bash
TOPIC=astra-ps-patient-audit-events-v2
FROM='2026-01-01 00:00:00'; UNTIL='2026-04-01 00:00:00'; RANGE=b
DIR=/data/data-tmp/snowflake/landing_dev/$TOPIC-$RANGE

python3 export_snowflake_extracts.py --connection astra_dev --database PS_DB_DEV \
  --output-dir $DIR --table landing_events --topics $TOPIC --from "$FROM" --until "$UNTIL"    # range a: no --from
python3 load_snowflake_extract.py --input-dir $DIR --tables raw_events --raw-database ipa --allow-nonempty --yes
```

```sql
select count() from ipa.raw_events final
where kafka_topic = 'astra-ps-patient-audit-events-v2'
  and kafka_timestamp >= '2026-01-01 00:00:00' and kafka_timestamp <= '2026-04-01 00:00:00';
```

`snow` may hold a whole result in memory (not measured).
On a large range, run the export under `/usr/bin/time -v` and read "Maximum
resident set size"; use narrower ranges if it is close to the machine's memory.

## 8. Remove duplicate copies (optional)

`select ... final` is already correct, and background merges remove copies over time, with no guaranteed schedule. To
remove them now, run these as an admin (`optimize` needs a privilege the loader user does not have).

Count the extra copies (no `final`, which would hide them):

```sql
select kafka_topic, count() as row_count, uniqExact(kafka_partition, kafka_offset) as unique_keys,
       row_count - unique_keys as duplicates
from ipa.raw_events
group by kafka_topic with totals order by kafka_topic;
```

Generate one statement for each affected partition:

```sql
select concat('optimize table ipa.raw_events partition (', toString(toYYYYMM(kafka_timestamp)),
              ', \'', kafka_topic, '\') final settings alter_sync = 2;') as statement,
       count() - uniqExact(kafka_partition, kafka_offset) as duplicates
from ipa.raw_events
group by toYYYYMM(kafka_timestamp), kafka_topic
having duplicates > 0
order by duplicates desc;
```

Run the generated statements one at a time. Each rewrites its whole partition and keeps the copy with the latest
`ingest_ts`. `alter_sync = 2` waits for all replicas.

Count again. If copies still show just after the statements, a replica may be behind: run the count again, or add
`settings select_sequential_consistency = 1` to it.

## 9. Final check and clean up

Run the queries of steps 2 and 3 again.
For each topic loaded, ClickHouse up to the cutoff must match Snowflake up to
the cutoff:

```sql
select kafka_topic, count() from ipa.raw_events final
where kafka_timestamp <= '2026-12-18 00:00:00' group by kafka_topic order by kafka_topic;
```

```bash
snow sql -c astra_dev --role PS_ALL_TENANTS --warehouse PS_WH_QUERIES -q "
select RECORD_METADATA:topic::string as topic,
       count(distinct RECORD_METADATA:partition::int, RECORD_METADATA:offset::bigint) as messages
from PS_DB_DEV.LANDING.EVENTS
where to_timestamp_ntz(RECORD_METADATA:CreateTime::bigint, 3) <= '2026-12-18 00:00:00'
group by 1 order by 1"

rm -r /data/data-tmp/snowflake/landing_dev /data/data-tmp/snowflake/landing_sample /data/data-tmp/snowflake/.ch_pw_raw
```

An admin then runs `DROP USER ps_raw_backfill_loader;` and removes the IP
allowlist entry.
