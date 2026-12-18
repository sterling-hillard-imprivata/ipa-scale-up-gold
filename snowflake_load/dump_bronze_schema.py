#!/usr/bin/env python3
"""
Regenerate bronze_schema.json: every column (name, type, in table order) of the Bronze tables, of
patient_secure.locations and of the IDV inquiry table, read from a throwaway local ClickHouse after the real migrations ran.
convert_snowflake_extract.py serializes each value by these types, so they come from the
migrations and are never written by hand. Re-run after a migration changes a Bronze table.

    python3 dump_bronze_schema.py [--migrations DIR] [--output bronze_schema.json]

Needs docker (or podman as `docker`) and the clickhouse-with-goose image; see local_clickhouse.py.
"""

import argparse
import json
import os
import sys

from local_clickhouse import BRONZE_MIGRATIONS, DEFAULT_MIGRATIONS, LocalClickHouse

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUTPUT = os.path.join(HERE, "bronze_schema.json")
BRONZE_TABLES = ["patient_audit_events", "activity_events", "data_import_events", "face_biometric_events",
                 "configuration_audit_events", "photo_events", "hl7_outbound_events", "locations"]
# Not a Bronze table: the IDV inquiry table that --idv writes to, in the icp_idv database. Its columns
# come from the stand-in the local server creates (the columns the Gold views read), because the real
# table is a refreshable view over the IDV pipeline's own tables.
IDV_TABLE = "idv_proofing_events_silver_mv"


DATABASE = "patient_secure"
IDV_DATABASE = "icp_idv"


def columns_sql(database: str, table: str) -> str:
    """The statement that reads one table's columns in table order. The load driver runs the same text on the
    host it loads into and compares the answer with this script's output, so the two must never differ."""
    return (f"SELECT name, type FROM system.columns WHERE database = '{database}' AND table = '{table}' "
            "ORDER BY position FORMAT TSVRaw")


def parse_columns(text: str) -> list:
    """[{"name", "type"}] in the order of the rows of columns_sql's answer. The type is ClickHouse's own text,
    kept exactly as it is (no normalisation): the converter serializes values by it."""
    columns = []
    for line in text.splitlines():
        name, type_ = line.split("\t")
        columns.append({"name": name, "type": type_})
    return columns


def dump(ch) -> dict:
    schema = {t: parse_columns(ch.query(columns_sql(DATABASE, t))) for t in BRONZE_TABLES}
    schema[IDV_TABLE] = parse_columns(ch.query(columns_sql(IDV_DATABASE, IDV_TABLE)))
    empty = [t for t, cols in schema.items() if not cols]
    if empty:
        raise RuntimeError(f"no columns found in patient_secure for {empty}; were the migrations applied?")
    return schema


def main():
    ap = argparse.ArgumentParser(description="Regenerate bronze_schema.json from the migrations")
    ap.add_argument("--migrations", default=DEFAULT_MIGRATIONS)
    ap.add_argument("--output", default=DEFAULT_OUTPUT)
    args = ap.parse_args()
    with LocalClickHouse(migrations_dir=args.migrations) as ch:
        ch.apply_migrations(BRONZE_MIGRATIONS)
        schema = dump(ch)
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(schema, f, indent=1)
        f.write("\n")
    print(f"wrote {args.output}: " + ", ".join(f"{t} {len(c)} columns" for t, c in schema.items()))


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        sys.exit(f"ERROR: {e}")
