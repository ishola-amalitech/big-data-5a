"""Investigate repeated order lines and test a latest-export rule without writing tables."""

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F

from read_orders import read_order_lines
from read_reference import read_products, read_promotions


# One order can contain several products, and even the same product on different
# lines. Using the line number with the order ID keeps those legitimate lines.
LINE_KEY = ("order_id", "line_no")
OUTCOMES = ("retained_rows", "extra_exact_copies", "superseded_rows", "needs_review")


def classify_versions(orders: DataFrame) -> DataFrame:
    """Count how each raw row fares under the proposed latest-export rule."""
    # Keep the export clock in the comparison. Equal business details exported
    # on separate dates are snapshots. An exact copy repeats that clock too.
    versions = orders.groupBy(*orders.columns).agg(F.count("*").alias("raw_rows"))
    by_line = Window.partitionBy(*LINE_KEY)
    latest = F.max("exported_at").over(by_line)
    valid_key = (
        F.col("order_id").isNotNull() & (F.trim("order_id") != "")
        & F.col("line_no").isNotNull() & (F.col("line_no") > 0)
    )

    # A missing clock prevents us from knowing which version is newest. A tie
    # at the newest clock can only be kept if the tied rows were exact copies
    # and therefore already collapsed into one group above.
    missing_clock = F.max(F.col("exported_at").isNull().cast("int")).over(by_line) == 1
    versions = versions.withColumn("at_latest_export", F.col("exported_at") == latest)
    latest_versions = F.sum(F.col("at_latest_export").cast("int")).over(by_line)
    decidable = valid_key & ~missing_clock & (latest_versions == 1)

    # Each version contributes one retained or superseded row, plus its extra
    # exact copies. For an ambiguous key, record all its raw rows for review.
    return versions.select(
        "*",
        F.date_format("order_ts", "yyyy-MM").alias("order_month"),
        F.sum("raw_rows").over(by_line).alias("rows_for_line"),
        F.when(decidable & F.col("at_latest_export"), 1).otherwise(0).alias("retained_rows"),
        F.when(decidable, F.col("raw_rows") - 1).otherwise(0).alias("extra_exact_copies"),
        F.when(decidable & ~F.col("at_latest_export"), 1).otherwise(0).alias("superseded_rows"),
        F.when(~decidable, F.col("raw_rows")).otherwise(0).alias("needs_review"),
    )


def match_promotion_windows(
    spark: SparkSession, root: Path, rows: DataFrame, timestamp: str = "order_ts"
) -> DataFrame:
    """Match rows to the calendar by the specified timestamp and product category."""
    products, _ = read_products(spark, root / "reference/products.parquet")
    categories = products.select("product_id", F.col("category").alias("product_category"))
    promotions, _ = read_promotions(spark, root / "reference/promotions.csv")

    lines = rows.join(F.broadcast(categories), "product_id", "left").alias("lines")
    calendar = F.broadcast(promotions).alias("calendar")
    # Keep Adwoa's category rule, with an inclusive start and exclusive end.
    # The caller selects the recorded or adjusted clock for the comparison.
    category_matches = (
        (F.col("calendar.category") == "ALL")
        | (F.col("lines.product_category") == F.col("calendar.category"))
    )
    in_window = (
        (F.col(f"lines.{timestamp}") >= F.col("calendar.starts_at_local"))
        & (F.col(f"lines.{timestamp}") < F.col("calendar.ends_at_local"))
        & category_matches
    )
    return lines.join(calendar, in_window).select(
        "lines.*", F.col("calendar.promo_code").alias("promotion")
    )


def invalid_order_status() -> Column:
    """Flag missing or unfamiliar order statuses."""
    return F.col("status").isNull() | ~F.col("status").isin(
        "cancelled", "delivered", "pending", "returned"
    )


def invalid_order_values(timestamp: str = "order_ts") -> Column:
    """Flag values that would make a line's timestamp or amount unusable."""
    gross = F.col("quantity") * F.col("unit_price_ghs")
    return (
        F.col("order_id").isNull()
        | (F.trim("order_id") == "")
        | F.col(timestamp).isNull()
        | gross.isNull()
        | (F.col("quantity") <= 0)
        | (F.col("unit_price_ghs") < 0)
        | F.col("discount_ghs").isNull()
        | (F.col("discount_ghs") < 0)
        | (F.col("discount_ghs") > gross)
    )


def validate_sales_inputs(orders: DataFrame, timestamp: str = "order_ts") -> None:
    """Stop revenue comparisons when Spark would hide invalid inputs in aggregates."""
    # SQL aggregates skip nulls. Surface the exception before showing totals.
    # Keep Adwoa's existing eligibility rule for this read-only comparison.
    checks = orders.agg(
        F.count_if(invalid_order_status()).alias("invalid_status"),
        F.count_if(
            (F.col("status") != "cancelled") & invalid_order_values(timestamp)
        ).alias("invalid_sale"),
    ).first()
    if checks is not None and (checks.invalid_status or checks.invalid_sale):
        raise ValueError(
            f"Cannot compare promotion revenue: {checks.invalid_status} rows with missing "
            f"or unknown status and {checks.invalid_sale} eligible rows with invalid "
            "order IDs, timestamps or amounts"
        )


def show_changes(spark: SparkSession, root: Path, versions: DataFrame) -> None:
    """Compare raw and latest-version promotion counts using the same window rules."""
    validate_sales_inputs(versions)
    matched = match_promotion_windows(spark, root, versions)
    eligible = F.col("status") != "cancelled"
    retained_and_eligible = eligible & (F.col("retained_rows") == 1)
    net_revenue = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
    raw_revenue = F.when(eligible, net_revenue * F.col("raw_rows")).otherwise(0)
    latest_revenue = F.when(retained_and_eligible, net_revenue).otherwise(0)

    # An order with more than one eligible line counts once. Revenue is a sum
    # over its eligible lines, so raw repeat rows can inflate revenue even
    # when they leave the distinct order count unchanged.
    impact = matched.groupBy("promotion").agg(
        F.count_distinct(F.when(eligible, F.col("order_id"))).alias("raw_orders"),
        F.count_distinct(F.when(retained_and_eligible, F.col("order_id"))).alias("latest_orders"),
        F.sum(raw_revenue).alias("raw_revenue_ghs"),
        F.sum(latest_revenue).alias("latest_revenue_ghs"),
    ).withColumn("revenue_change_ghs", F.col("latest_revenue_ghs") - F.col("raw_revenue_ghs"))
    changed = impact.where(
        (F.col("raw_orders") != F.col("latest_orders")) | (F.col("revenue_change_ghs") != 0)
    )
    print(f"Promotion windows with changed order counts or revenue: {changed.count()}")
    changed.orderBy(F.desc(F.abs("revenue_change_ghs")), "promotion").show(10, truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    root: Path = parser.parse_args().export_dir
    spark = SparkSession.builder.appName("lab5a-profile-order-line-versions").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        orders, expected_rows = read_order_lines(spark, root / "orders")
        versions = classify_versions(orders).persist()

        totals = ("raw_rows", *OUTCOMES)
        month_totals = [F.sum(name).alias(name) for name in totals]
        by_month = versions.groupBy("order_month").agg(*month_totals)
        print("Order-line reconciliation by order month:")
        by_month.orderBy("order_month").show(100, truncate=False)
        # Check each month as well as the footer total. Offsetting month-level
        # errors could otherwise pass a whole-export check.
        month_mismatch = F.col("raw_rows") != F.expr(" + ".join(OUTCOMES))
        total = by_month.agg(
            *[F.sum(name).alias(name) for name in totals],
            F.count_if(month_mismatch).alias("unbalanced_months"),
        ).first()
        if total is None or total.raw_rows != expected_rows or total.unbalanced_months:
            raise ValueError(f"Order-line reconciliation failed: {total}")
        print(total.asDict())

        # Structs preserve null as a meaningful field value in the comparison.
        # Exclude the export clock so the count reflects changes to order data.
        details = [name for name in orders.columns if name not in (*LINE_KEY, "exported_at")]
        checked_fields = ("status", "quantity", "unit_price_ghs", "discount_ghs")
        repeated = versions.where(F.col("rows_for_line") > 1).groupBy(*LINE_KEY).agg(
            F.count_distinct(F.struct(*details)).alias("detail_versions"),
            *[F.count_distinct(F.struct(name)).alias(name) for name in checked_fields],
        )
        print("Repeated line keys and counts of keys whose details changed:")
        change_counts = [
            F.count_if(F.col(name) > 1).alias(f"changed_{name}")
            for name in ("detail_versions", *checked_fields)
        ]
        repeated.agg(F.count("*").alias("repeated_keys"), *change_counts).show(truncate=False)
        print("Raw and retained rows by status:")
        versions.groupBy("status").agg(
            F.sum("raw_rows").alias("raw_rows"), F.sum("retained_rows").alias("retained_rows")
        ).orderBy("status").show(truncate=False)
        print("Example of an order-line cancellation across exports:")
        # Look at the full sequence for lines whose newest version is cancelled.
        # Keep only examples where the line had a different earlier status.
        cancellations = versions.where(
            (F.col("rows_for_line") > 1)
            & (F.col("status") == "cancelled")
            & (F.col("retained_rows") == 1)
        ).select(*LINE_KEY)
        example = versions.join(cancellations, list(LINE_KEY), "left_semi").groupBy(*LINE_KEY).agg(
            F.sort_array(F.collect_list(F.struct("exported_at", "status"))).alias("history"),
            F.count_distinct(F.struct("status")).alias("status_count"),
        ).where(F.col("status_count") > 1).orderBy(*LINE_KEY).limit(1)
        # The status sequence is sufficient evidence without the order identifier.
        example.select("history").show(truncate=False)
        show_changes(spark, root, versions)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
