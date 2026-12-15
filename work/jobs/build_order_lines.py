"""Build the Iceberg order-line history from the cohort export and shopper events.

Reconcile every raw row to a version outcome, align the latest lines to the
matching shopper-events snapshot, and verify the published rows by corrected
order month. Preserve all supported statuses and the recorded Finance amounts.
"""

import argparse
from decimal import Decimal
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from iceberg_tables import history_namespace, read_current_snapshot, write_monthly_table
from order_clock import align_order_clock, order_customer_number, purchase_clock_evidence
from profile_order_line_versions import (
    LINE_KEY,
    OUTCOMES,
    classify_versions,
    invalid_order_status,
    invalid_order_values,
)
from read_orders import read_order_lines
from read_reference import read_products


def reconcile_versions(versions: DataFrame, expected_rows: int) -> int:
    """Account for all received rows using the month on the original order clock."""
    if expected_rows == 0:
        raise ValueError("The order export contains no rows")
    summaries = versions.groupBy("order_month").agg(
        *[F.sum(field).alias(field) for field in ("raw_rows", *OUTCOMES)]
    )
    seen = retained = needs_review = 0
    bad_months: list[str | None] = []
    print("Raw order-line reconciliation by recorded month:")
    for row in summaries.orderBy("order_month").collect():
        print(row.asDict())
        seen += row.raw_rows
        retained += row.retained_rows
        needs_review += row.needs_review
        if row.raw_rows != sum(row[field] for field in OUTCOMES):
            bad_months.append(row.order_month)
    if seen != expected_rows or bad_months or needs_review:
        raise ValueError(
            f"Order-line reconciliation failed. Spark read {seen:,} of {expected_rows:,} "
            f"footer rows. Unbalanced months {bad_months}. {needs_review:,} rows need "
            "review for an invalid line key, missing export timestamp, or tied latest versions."
        )
    return retained


def prepare_latest_lines(
    versions: DataFrame, products: DataFrame, shopper_events: DataFrame
) -> DataFrame:
    """Attach the clock and category evidence to the latest version of each line."""
    latest = versions.where(F.col("retained_rows") == 1)
    evidence = purchase_clock_evidence(shopper_events, "event_ts")
    # Evidence contains one row per order, and the catalogue reader has
    # checked uniqueness by product. Left joins keep missing matches visible.
    return (
        align_order_clock(latest, evidence)
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .withColumn("customer_number", order_customer_number())
    )


def validate_latest_lines(checked: DataFrame, expected_rows: int) -> None:
    """Reject missing or contradictory evidence before publishing corrected times."""
    customer = F.col("customer_number")
    purchase_matches_customer = (
        (customer == F.col("min_purchase_customer"))
        & (customer == F.col("max_purchase_customer"))
        & (F.col("unusable_purchase_customer_rows") == 0)
    )
    # All generated history orders have independently logged purchases. Fail
    # before writing if any clock is unsupported or the linked customer differs.
    issues = {
        "invalid_status": invalid_order_status(),
        "invalid_values": invalid_order_values(),
        "unknown_product": F.col("category").isNull(),
        "missing_purchase_clock": F.col("last_purchase").isNull(),
        "invalid_customer": customer.isNull() | (customer <= 0),
        "purchase_customer_mismatch": (
            F.col("purchase_rows").isNotNull()
            & ~F.coalesce(purchase_matches_customer, F.lit(False))
        ),
        "unsupported_channel_or_gap": (
            F.col("channel").isNull()
            | ~F.col("channel").isin("web", "app", "whatsapp")
            | (F.col("clock_case") == "other gap")
        ),
    }
    audit = checked.agg(
        F.count("*").alias("latest_lines"),
        *[F.count_if(condition).alias(label) for label, condition in issues.items()],
        F.count_if(F.col("clock_case") == "app clock one hour ahead").alias("shifted_lines"),
        F.count_if(
            F.to_date("order_ts") != F.to_date("estimated_order_ts")
        ).alias("day_changes"),
        F.count_if(
            F.trunc("order_ts", "month") != F.trunc("estimated_order_ts", "month")
        ).alias("month_changes"),
    ).first()
    if audit is None:
        raise ValueError("No order-line clock audit was returned")
    print(f"Latest order-line validation and clock audit: {audit.asDict()}")
    if audit.latest_lines != expected_rows or any(audit[label] for label in issues):
        raise ValueError("Latest order-line validation failed. See the aggregate audit counts.")


def select_curated_columns(checked: DataFrame) -> DataFrame:
    """Keep sale details, corrected order time, and the original values for audit."""
    # Preserve cancelled, pending, and returned lines for traceability. The
    # promotion report will decide eligibility. Keep revenue derived from
    # quantity, unit price, and discount so future corrections stay consistent.
    return checked.select(
        *LINE_KEY, "product_id", "category", "quantity", "unit_price_ghs",
        "discount_ghs", "promo_code", "channel", "city", "status",
        F.col("customer_number").alias("customer_id"),
        F.col("customer_id").alias("customer_id_raw"),
        F.col("estimated_order_ts").cast("timestamp").alias("order_ts"),
        F.col("order_ts").cast("timestamp").alias("order_ts_raw"),
        F.col("exported_at").cast("timestamp").alias("exported_at"),
        F.col("last_purchase").cast("timestamp").alias("purchase_ts"),
        F.when(F.col("clock_case") == "app clock one hour ahead", -3600)
        .otherwise(0).alias("clock_adjustment_seconds"),
    )


def month_totals(orders: DataFrame) -> dict[str, tuple[int, int, Decimal, int]]:
    """Summarize corrected months so the write can be checked at the table's grain."""
    totals = orders.groupBy(F.date_format("order_ts", "yyyy-MM").alias("order_month")).agg(
        F.count("*").alias("lines"),
        F.count_distinct(F.struct(*LINE_KEY)).alias("unique_lines"),
        # Include all statuses for data-integrity verification. This sum is
        # only used to verify the write and is excluded from the sales report.
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias("net"),
        F.count_if(F.col("clock_adjustment_seconds") != 0).alias("shifted_lines"),
    )
    return {
        row.order_month: (row.lines, row.unique_lines, row.net, row.shifted_lines)
        for row in totals.collect()
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    parser.add_argument("--namespace", required=True, type=history_namespace)
    args = parser.parse_args()
    root: Path = args.export_dir
    namespace: str = args.namespace
    if namespace != "development" and root.resolve() != Path("/home/jovyan/data/history"):
        parser.error("this namespace requires the full export at /home/jovyan/data/history")
    spark = (
        SparkSession.builder.appName("lab5a-build-order-lines")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        target = f"lake.{namespace}.order_lines"
        has_correction_reason = spark.catalog.tableExists(target) and (
            "correction_reason" in spark.table(target).schema.fieldNames()
        )
        if has_correction_reason and (
            spark.table(target).where(F.col("correction_reason").isNotNull()).limit(1).count()
        ):
            raise ValueError(f"{target} has Finance corrections that a raw rebuild would lose")

        events_table = f"lake.{namespace}.shopper_events"
        events_snapshot, events = read_current_snapshot(spark, events_table)
        print(f"Using {events_table} snapshot {events_snapshot} for purchase clocks")
        orders, raw_count = read_order_lines(spark, root / "orders")
        products, _ = read_products(spark, root / "reference/products.parquet")
        versions = classify_versions(orders).persist(StorageLevel.DISK_ONLY)
        checked: DataFrame | None = None
        try:
            latest_count = reconcile_versions(versions, raw_count)
            checked = prepare_latest_lines(versions, products, events)
            checked.persist(StorageLevel.DISK_ONLY)
            validate_latest_lines(checked, latest_count)
            lines = select_curated_columns(checked)
            expected = month_totals(lines)
            if sum(counts[0] for counts in expected.values()) != latest_count or any(
                count != unique for count, unique, _, _ in expected.values()
            ):
                raise ValueError("Corrected order lines do not match the reconciled line grain")

            # The raw rebuild supplies recorded discounts. When the schema
            # has evolved, provide its nullable reason column so the writer
            # still matches the table before Finance corrections are applied.
            if has_correction_reason:
                lines = lines.withColumn("correction_reason", F.lit(None).cast("string"))
            snapshot, published = write_monthly_table(
                spark, lines, namespace, "order_lines", "order_ts"
            )
            if month_totals(published) != expected:
                raise RuntimeError(f"Order-line snapshot {snapshot} failed corrected-month checks")
            print(f"Verified {latest_count:,} order lines across {len(expected)} months")
        finally:
            if checked is not None:
                checked.unpersist()
            versions.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
