"""Evolve the existing Iceberg history tables to day and category partitions.

Verify that each migration preserves the data snapshot and live file entries.
Optionally prove mixed-layout reads and new-write behavior on a disposable table.
"""

import argparse
import re
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession, functions as F

from iceberg_tables import history_namespace, live_files, read_current_snapshot, write_monthly_table


HISTORY_TABLES = {"shopper_events": "event_ts", "order_lines": "order_ts"}


def sql(spark: SparkSession, statement: str) -> DataFrame:
    """Execute fixed lab SQL; the PySpark stub leaves positional args untyped."""
    return spark.sql(statement)  # pyright: ignore[reportUnknownMemberType]


def current_partition_fields(spark: SparkSession, table: str) -> tuple[str, ...]:
    """Read the partition transforms for new writes from Spark's table DDL."""
    row = sql(spark, f"SHOW CREATE TABLE {table}").first()
    if row is None:
        raise ValueError(f"Could not inspect the layout of {table}")
    ddl: str = row[0]
    match = re.search(r"(?m)^PARTITIONED BY \(([^\n]+)\)$", ddl)
    if match is None:
        raise ValueError(f"No supported partition transforms found on {table}")
    return tuple(field.strip().replace("`", "") for field in match.group(1).split(","))


def evolve_table(spark: SparkSession, table: str, timestamp: str) -> None:
    """Move month to day and add category, resuming safely after either commit."""
    monthly = (f"months({timestamp})",)
    daily = (f"days({timestamp})",)
    target = (*daily, "category")
    current = current_partition_fields(spark, table)
    if current not in (monthly, daily, target):
        raise ValueError(f"Unsupported layout on {table}: {current}")
    snapshot, _ = read_current_snapshot(spark, table)
    before_files = live_files(spark, table)

    # Iceberg applies each SQL change to metadata. The intermediate daily
    # spec is usable, and a retry can apply just the remaining category field.
    if current == monthly:
        sql(
            spark,
            f"ALTER TABLE {table} REPLACE PARTITION FIELD {timestamp}_month "
            f"WITH days({timestamp})",
        )
    if current != target:
        sql(spark, f"ALTER TABLE {table} ADD PARTITION FIELD category")

    actual = current_partition_fields(spark, table)
    committed_snapshot, _ = read_current_snapshot(spark, table)
    if (
        actual != target
        or committed_snapshot != snapshot
        or live_files(spark, table) != before_files
    ):
        raise RuntimeError(f"Failed to verify the partition metadata change on {table}")
    print(f"{table}: {current} -> {actual}")
    print(f"Verified snapshot {snapshot} and {len(before_files)} file entries")


def verify_mixed_layout(spark: SparkSession) -> None:
    """Prove new writes use the new spec and a query can still see old files."""
    # Use only synthetic records and a unique development table. Two dates
    # and two categories make both partition fields visible in file metadata.
    name = f"partition_layout_check_{uuid4().hex}"
    table = f"lake.development.{name}"
    old_rows = sql(spark, """
        SELECT * FROM VALUES
            (TIMESTAMP '2026-03-17 10:00:00', 'Fashion'),
            (TIMESTAMP '2026-03-17 11:00:00', 'Groceries')
        AS sample (event_ts, category)
    """)
    try:
        snapshot, _ = write_monthly_table(spark, old_rows, "development", name, "event_ts")
        evolve_table(spark, table, "event_ts")
        new_rows = sql(spark, """
            SELECT * FROM VALUES
                (TIMESTAMP '2026-03-17 12:00:00', 'Fashion'),
                (TIMESTAMP '2026-03-17 13:00:00', 'Groceries'),
                (TIMESTAMP '2026-03-18 10:00:00', 'Fashion')
            AS sample (event_ts, category)
        """)
        new_rows.writeTo(table).append()
        files = spark.table(f"{table}.files")
        counts = {
            row.spec_id: row.rows
            for row in files.groupBy("spec_id").agg(F.sum("record_count").alias("rows")).collect()
        }
        partitions = {
            (row.day, row.category)
            for row in files.where(F.col("spec_id") != 0).select(
                F.col("partition.event_ts_day").cast("string").alias("day"),
                F.col("partition.category").alias("category"),
            ).collect()
        }
        expected = {
            ("2026-03-17", "Fashion"): 2,
            ("2026-03-17", "Groceries"): 2,
            ("2026-03-18", "Fashion"): 1,
        }
        daily_totals = (
            spark.table(table)
            .where(
                (F.col("event_ts") >= F.lit("2026-03-17").cast("timestamp"))
                & (F.col("event_ts") < F.lit("2026-03-19").cast("timestamp"))
            )
            .groupBy(F.to_date("event_ts").cast("string").alias("day"), "category")
            .count()
        )
        observed = {
            (row.day, row.category): row["count"] for row in daily_totals.collect()
        }
        historical = sql(spark, f"SELECT * FROM {table} VERSION AS OF {snapshot}").count()
        if (
            counts.get(0) != 2
            or len(counts) != 2
            or set(counts.values()) != {2, 3}
            or partitions != set(expected)
            or observed != expected
            or historical != 2
        ):
            raise RuntimeError(f"Mixed-layout read failed: files={counts}, query={observed}")
        print(f"Verified file rows by spec {counts}, daily counts {sorted(observed.items())}")
        print(f"Original monthly snapshot {snapshot} still returned {historical} rows")
    finally:
        # Only this job's unique scratch path can be removed.
        sql(spark, f"DROP TABLE IF EXISTS {table} PURGE")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", required=True, type=history_namespace)
    parser.add_argument("--verify-mixed-layout", action="store_true")
    args = parser.parse_args()
    namespace: str = args.namespace
    spark = (
        SparkSession.builder.appName("lab5a-evolve-partition-layout")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        if args.verify_mixed_layout:
            verify_mixed_layout(spark)
        for name, timestamp in HISTORY_TABLES.items():
            evolve_table(spark, f"lake.{namespace}.{name}", timestamp)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
