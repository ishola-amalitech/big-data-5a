"""Build and verify one Iceberg row per valid shopper event from a cohort export.

Read the original clickstream and catalogue, print a raw-row reconciliation,
and publish shopper_events only after the input checks pass. Record the
committed snapshot and compare its month and era counts with the reconciliation.
"""

import argparse
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.functions.partitioning import months

from parquet_source import inventory_parquet
from profile_clickstream_duplicates import (
    classify_payloads,
    group_raw_events,
    normalized_event_type,
)
from read_clickstream import SOURCE_SCHEMAS
from read_reference import read_products


def prepare_events(spark: SparkSession, files: dict[str, list[Path]]) -> DataFrame:
    """Translate the two layouts to common columns after grouping exact payloads."""
    layouts: list[DataFrame] = []
    for era, paths in files.items():
        if not paths:
            continue
        raw = group_raw_events(spark, era, paths)
        # The Spark session runs in UTC, so the legacy Ghana wall-clock value
        # and the platform's UTC instant can share one timestamp representation.
        # Keep the original price columns and event label for audit. Divide a
        # decimal by 100 so pesewas never pass through binary floating point.
        if era == "legacy":
            raw = (
                raw.withColumn("price_pesewas", F.lit(None).cast("bigint"))
                .withColumn("app_version", F.lit(None).cast("string"))
                .withColumn("price_cedis", F.col("price_ghs").try_cast("decimal(20,2)"))
            )
        else:
            raw = (
                raw.withColumn("price_ghs", F.lit(None).cast("double"))
                .withColumn(
                    "price_cedis",
                    (F.col("price_pesewas").cast("decimal(19,0)") / 100).cast("decimal(20,2)"),
                )
            )
        layouts.append(
            raw.withColumn("era", F.lit(era))
            .withColumn("event_local", F.col("event_ts").cast("timestamp_ntz"))
            .withColumn("event_type_raw", F.col("event_type"))
            .withColumn("event_type", normalized_event_type())
            .drop("event_ts")
        )
    combined = layouts[0]
    for layout in layouts[1:]:
        combined = combined.unionByName(layout)
    # Classify across both eras so conflicting records for an ID are never
    # collapsed just because their normalized fields appear the same.
    return classify_payloads(combined)


def check_reconciliation(
    classified: DataFrame, expected_rows: dict[str, int]
) -> dict[tuple[str, str | None], int]:
    """Account for all raw rows and stop before writing on unsupported data."""
    # Unknown product IDs are errors. A null product (such as a search) and a
    # null price are both legitimate and survive. Legacy prices must be exact
    # to the cent before conversion so invalid input is never silently rounded.
    bad_event = (
        F.col("event_local").isNull()
        | F.col("event_type").isNull()
        | ~F.col("event_type").isin("view", "cart_add", "purchase", "search", "wishlist")
        | (F.col("product_id").isNotNull() & F.col("category").isNull())
        | (
            F.col("price_ghs").isNotNull()
            & (F.col("price_cedis").isNull() | (F.col("price_ghs") != F.round("price_ghs", 2)))
        )
        | (F.col("price_cedis") < 0)
    )
    outcomes = ("retained_rows", "extra_copies", "conflict_rows", "missing_id_rows")
    summaries = classified.groupBy("era", "event_month").agg(
        *[F.sum(field).alias(field) for field in ("raw_rows", *outcomes)],
        F.count_if((F.col("retained_rows") == 1) & bad_event).alias("invalid_events"),
    )
    seen = dict.fromkeys(expected_rows, 0)
    retained: dict[tuple[str, str | None], int] = {}
    errors: list[str] = []
    for row in summaries.orderBy("era", "event_month").collect():
        era: str = row.era
        month: str | None = row.event_month
        print(row.asDict())
        seen[era] += row.raw_rows
        retained[(era, month)] = row.retained_rows
        if row.raw_rows != sum(row[field] for field in outcomes):
            errors.append(f"{era} {month}: raw rows did not reconcile")
        if row.conflict_rows or row.missing_id_rows or row.invalid_events:
            errors.append(f"{era} {month}: unresolved IDs or invalid event values")
    if seen != expected_rows:
        errors.append(f"Spark totals {seen} do not match Parquet footers {expected_rows}")
    if errors:
        raise ValueError("Shopper event validation failed. " + ". ".join(errors))
    return retained


def write_events(
    spark: SparkSession,
    classified: DataFrame,
    namespace: str,
    expected_months: dict[tuple[str, str | None], int],
) -> None:
    """Commit a full event rebuild and verify the resulting Iceberg snapshot."""
    table = f"lake.{namespace}.shopper_events"
    # Keep one canonical ID for joins while retaining how anonymous browsing was
    # recorded. The path is relative to the clickstream root and keeps delivery
    # evidence, including the ingest date on newer files.
    events = classified.where(F.col("retained_rows") == 1).select(
        "event_id", "session_id", "product_id", "category", "event_type", "event_type_raw",
        "device", "city", "referrer", "order_id", "era", "app_version", "first_source_file",
        F.col("event_local").cast("timestamp").alias("event_ts"),
        F.when(F.col("customer_id") > 0, F.col("customer_id")).alias("customer_id"),
        F.col("customer_id").alias("customer_id_raw"),
        F.col("price_cedis").alias("price_ghs"),
        F.col("price_ghs").alias("price_ghs_raw"),
        F.col("price_pesewas").alias("price_pesewas_raw"),
    )
    create_namespace = f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}"
    # PySpark leaves the unused positional SQL-parameter list untyped.
    spark.sql(create_namespace)  # pyright: ignore[reportUnknownMemberType]
    writer = events.writeTo(table)
    if spark.catalog.tableExists(table):
        # Overwrite all rows while preserving the existing table and snapshots.
        writer.overwrite(F.lit(True))
    else:
        writer.using("iceberg").partitionedBy(months("event_ts")).create()

    # Use the current Iceberg branch reference to pin the verification. The
    # local Hadoop catalog is intended to have a single writer.
    snapshot = spark.table(f"{table}.refs").where(F.col("name") == "main").first()
    if snapshot is None:
        raise RuntimeError(f"{table}: committed snapshot reference not found")
    snapshot_id: int = snapshot.snapshot_id
    print(f"Committed {table} snapshot {snapshot_id}")
    # Spark 4 uses native time-travel syntax for catalog tables.
    read_snapshot = f"SELECT * FROM {table} VERSION AS OF {snapshot_id}"
    published = spark.sql(read_snapshot)  # pyright: ignore[reportUnknownMemberType]
    month_counts = (
        published
        .groupBy("era", F.date_format("event_ts", "yyyy-MM").alias("event_month"))
        .count().collect()
    )
    observed = {(row.era, row.event_month): row["count"] for row in month_counts}
    if observed != {key: count for key, count in expected_months.items() if count}:
        raise RuntimeError(f"{table} snapshot {snapshot_id}: published row counts did not match")
    print(f"Verified {sum(observed.values()):,} shopper events in {table}, snapshot {snapshot_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    parser.add_argument("--namespace", required=True, choices=("development", "curated"))
    args = parser.parse_args()
    root: Path = args.export_dir
    namespace: str = args.namespace
    files, expected_rows = inventory_parquet(root / "clickstream", "clickstream", SOURCE_SCHEMAS)
    if not sum(expected_rows.values()):
        parser.error(f"the clickstream export at {root} contains no events")
    # Make accidental replacement of the full table with the lab sample harder.
    if namespace == "curated" and root.resolve() != Path("/home/jovyan/data/history"):
        parser.error("the curated namespace requires the full export at /home/jovyan/data/history")
    spark = (
        SparkSession.builder.appName("lab5a-build-shopper-events")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        products, _ = read_products(spark, root / "reference/products.parquet")
        # The reader guarantees unique catalogue keys. A left join preserves
        # every grouped event for reconciliation, even if the lookup fails.
        checked = prepare_events(spark, files).join(
            F.broadcast(products.select("product_id", "category")), "product_id", "left"
        ).persist(StorageLevel.DISK_ONLY)
        try:
            expected_months = check_reconciliation(checked, expected_rows)
            write_events(spark, checked, namespace, expected_months)
        finally:
            checked.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
