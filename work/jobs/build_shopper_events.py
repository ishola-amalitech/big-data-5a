"""Build and verify one Iceberg row per valid shopper event from a cohort export.

Read the original clickstream and catalogue, print a raw-row reconciliation,
and publish shopper_events only after the input checks pass. Record the
committed snapshot and compare its month and era counts with the reconciliation.
"""

import argparse
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, functions as F

from iceberg_tables import history_namespace, write_monthly_table
from parquet_source import inventory_parquet, read_parquet
from profile_clickstream_duplicates import (
    classify_payloads,
    group_raw_events,
    normalized_event_type,
)
from read_clickstream import SOURCE_SCHEMAS
from read_reference import read_products


def prepare_events(
    spark: SparkSession, files: dict[str, list[Path]], predicate: Column | None = None
) -> DataFrame:
    """Translate the two layouts to common columns after grouping exact payloads."""
    if spark.conf.get("spark.lab5a.event_grouping", "payload_then_id") == "single_id":
        return group_events_by_id(spark, files, predicate)
    layouts: list[DataFrame] = []
    for era, paths in files.items():
        if not paths:
            continue
        raw = group_raw_events(spark, era, paths, predicate)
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


def group_events_by_id(
    spark: SparkSession, files: dict[str, list[Path]], predicate: Column | None
) -> DataFrame:
    """Compare complete payloads with one grouping on the stable event key."""
    layouts: list[DataFrame] = []
    for era, paths in files.items():
        if not paths:
            continue
        raw = read_parquet(spark, SOURCE_SCHEMAS[era], paths)
        if predicate is not None:
            raw = raw.where(predicate)
        if era == "legacy":
            raw = raw.withColumns({
                "price_pesewas": F.lit(None).cast("bigint"),
                "app_version": F.lit(None).cast("string"),
            })
        else:
            raw = raw.withColumn("price_ghs", F.lit(None).cast("double"))
        layouts.append(raw.withColumns({
            "era": F.lit(era),
            "event_local": F.col("event_ts").cast("timestamp_ntz"),
            "source_file": F.substring_index(F.input_file_name(), "/clickstream/", -1),
        }).drop("event_ts"))

    combined = layouts[0]
    for layout in layouts[1:]:
        combined = combined.unionByName(layout)
    # Minimum and maximum of the whole payload are equal exactly when
    # all records agree. Keep era in the comparison and source path out.
    # This saves the subsequent repartition by event ID on valid data.
    payload = F.struct(*(name for name in combined.columns if name not in ("event_id", "source_file")))
    grouped = combined.groupBy("event_id").agg(
        F.min(payload).alias("lower"),
        F.max(payload).alias("upper"),
        F.count("*").alias("raw_rows"),
        F.min("source_file").alias("first_source_file"),
    )
    has_id = F.col("event_id").isNotNull() & (F.trim("event_id") != "")
    exact = F.col("lower").eqNullSafe(F.col("upper"))
    return grouped.select(
        "event_id", "lower.*", "raw_rows", "first_source_file",
        F.when(has_id & exact, 1).otherwise(0).alias("retained_rows"),
        F.when(has_id & exact, F.col("raw_rows") - 1).otherwise(0).alias("extra_copies"),
        F.when(has_id & ~exact, F.col("raw_rows")).otherwise(0).alias("conflict_rows"),
        F.when(~has_id, F.col("raw_rows")).otherwise(0).alias("missing_id_rows"),
    ).withColumns({
        "event_month": F.date_format("event_local", "yyyy-MM"),
        "event_type_raw": F.col("event_type"),
        "event_type": normalized_event_type(),
        "price_cedis": F.when(
            F.col("era") == "legacy", F.col("price_ghs").try_cast("decimal(20,2)")
        ).otherwise(
            (F.col("price_pesewas").cast("decimal(19,0)") / 100).cast("decimal(20,2)")
        ),
    })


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


def select_curated_events(classified: DataFrame) -> DataFrame:
    """Project retained events onto the curated table's schema."""
    # Keep one canonical ID for joins while retaining how anonymous browsing was
    # recorded. The path is relative to the clickstream root and keeps delivery
    # evidence, including the ingest date on newer files.
    return classified.where(F.col("retained_rows") == 1).select(
        "event_id", "session_id", "product_id", "category", "event_type", "event_type_raw",
        "device", "city", "referrer", "order_id", "era", "app_version", "first_source_file",
        F.col("event_local").cast("timestamp").alias("event_ts"),
        F.when(F.col("customer_id") > 0, F.col("customer_id")).alias("customer_id"),
        F.col("customer_id").alias("customer_id_raw"),
        F.col("price_cedis").alias("price_ghs"),
        F.col("price_ghs").alias("price_ghs_raw"),
        F.col("price_pesewas").alias("price_pesewas_raw"),
    )


def write_events(
    spark: SparkSession,
    classified: DataFrame,
    namespace: str,
    expected_months: dict[tuple[str, str | None], int],
) -> None:
    """Commit a full event rebuild and verify the resulting Iceberg snapshot."""
    table = f"lake.{namespace}.shopper_events"
    snapshot_id, published = write_monthly_table(
        spark, select_curated_events(classified), namespace, "shopper_events", "event_ts"
    )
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
    parser.add_argument("--namespace", required=True, type=history_namespace)
    args = parser.parse_args()
    root: Path = args.export_dir
    namespace: str = args.namespace
    files, expected_rows = inventory_parquet(root / "clickstream", "clickstream", SOURCE_SCHEMAS)
    if not sum(expected_rows.values()):
        parser.error(f"the clickstream export at {root} contains no events")
    # Make accidental replacement of the full table with the lab sample harder.
    if namespace != "development" and root.resolve() != Path("/home/jovyan/data/history"):
        parser.error("this namespace requires the full export at /home/jovyan/data/history")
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
