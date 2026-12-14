"""Explain zero discounts and estimate Finance's impact without changing data."""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from profile_order_line_versions import LINE_KEY, classify_versions, match_promotion_windows
from read_orders import read_order_lines
from read_reference import read_corrections


def assess_corrections(corrections: DataFrame, versions: DataFrame) -> DataFrame:
    """Count every Finance record and identify safe candidates for the estimate."""
    # Collapse exact copies before the join. If details disagree for a key,
    # leave the whole key for review rather than guessing Finance's intent.
    requests = corrections.groupBy(*corrections.columns).count().withColumnRenamed("count", "records")
    requests = requests.withColumn("requests_for_line", F.count("*").over(Window.partitionBy(*LINE_KEY)))

    # Keep ambiguous source orders visible so they can be distinguished from
    # genuinely missing order lines. The summary has at most one row per key.
    targets = versions.groupBy(*LINE_KEY).agg(
        F.max("needs_review").alias("order_needs_review"),
        F.max(F.when(F.col("retained_rows") == 1, F.col("discount_ghs"))).alias("recorded_discount"),
        F.max(F.when(
            F.col("retained_rows") == 1, F.col("quantity") * F.col("unit_price_ghs")
        )).alias("line_gross"),
    )
    matched = requests.join(targets, list(LINE_KEY), "left")
    invalid_key = (
        F.col("order_id").isNull() | (F.trim("order_id") == "")
        | F.col("line_no").isNull() | (F.col("line_no") <= 0)
    )
    amount = F.col("correct_discount_ghs")
    # The Finance amount replaces the recorded discount. Its ceiling is the
    # value of the whole line (unit price times quantity), even for multi-unit orders.
    invalid_amount = (
        amount.isNull() | F.col("line_gross").isNull() | F.col("recorded_discount").isNull()
        | (amount < 0) | (amount > F.col("line_gross"))
    )
    return matched.withColumn(
        "outcome",
        F.when(invalid_key, "invalid line key")
        .when(F.col("requests_for_line") > 1, "conflicting requests")
        .when(F.col("order_needs_review").isNull(), "order line missing")
        .when(F.col("order_needs_review") > 0, "order version needs review")
        .when(invalid_amount, "amount needs review")
        .when(
            F.col("reason").isNull() | (F.trim("reason") == "") | F.col("raised_on").isNull(),
            "reason or date missing",
        )
        .when(amount == F.col("recorded_discount"), "amount already recorded")
        .otherwise("candidate"),
    )


def show_discount_cases(lines: DataFrame) -> None:
    """Group every latest line and illustrate why a zero discount can be valid."""
    no_code = F.col("promo_code").isNull() | (F.trim("promo_code") == "")
    zero_discount = F.col("discount_ghs") == 0
    gross = F.col("quantity") * F.col("unit_price_ghs")
    # A free gift is corroborated by both the gift code and its zero price.
    # A paid line with a promotion code and no discount deserves a closer look.
    case = (
        F.when(
            F.col("discount_ghs").isNull() | gross.isNull()
            | (F.col("discount_ghs") < 0) | (F.col("discount_ghs") > gross),
            "amount needs review",
        )
        .when(zero_discount & F.col("correct_discount_ghs").isNotNull(), "zero with Finance candidate")
        .when(zero_discount & (F.col("promo_code") == "FREEGIFT") & (gross == 0), "free gift")
        .when(zero_discount & no_code & (gross > 0), "full-price line")
        .when(zero_discount, "other zero for review")
        .otherwise("positive discount")
    )
    print("Discount cases on latest order lines:")
    lines.groupBy(case.alias("discount_case")).count().orderBy("discount_case").show(truncate=False)
    print("Where the paid zero-discount lines with promo codes occurred:")
    lines.where(zero_discount & (gross > 0) & ~no_code).groupBy("promo_code", "channel").agg(
        F.count("*").alias("zero_discount_lines"),
        F.count("correct_discount_ghs").alias("with_finance_candidate"),
    ).orderBy("promo_code", "channel").show(truncate=False)


def show_revenue_impact(spark: SparkSession, root: Path, lines: DataFrame) -> None:
    """Compare promotion-window revenue before and after the candidate replacements."""
    # Reuse the prior investigation's category and order-time window. Keep
    # Adwoa's cancellation rule so the only changed input is the discount.
    eligible = match_promotion_windows(spark, root, lines).where(F.col("status") != "cancelled")
    before = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
    discount_change = F.coalesce(F.col("correct_discount_ghs") - F.col("discount_ghs"), F.lit(0))
    print("Promotion windows with eligible correction candidates:")
    eligible.groupBy("promotion").agg(
        F.count("correct_discount_ghs").alias("affected_lines"),
        F.sum(before).alias("before_ghs"),
        F.sum(before - discount_change).alias("estimated_after_ghs"),
        F.sum(-discount_change).alias("revenue_change_ghs"),
    ).where(F.col("affected_lines") > 0).orderBy("promotion").show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    root: Path = parser.parse_args().export_dir
    spark = SparkSession.builder.appName("lab5a-profile-order-discounts").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        orders, expected_orders = read_order_lines(spark, root / "orders")
        versions = classify_versions(orders).persist()
        totals = versions.agg(*[F.sum(name).alias(name) for name in (
            "raw_rows", "retained_rows", "needs_review",
        )]).first()
        if totals is None or totals.raw_rows != expected_orders:
            raise ValueError(f"Order rows do not match the raw footer count of {expected_orders}: {totals}")
        print(
            f"Raw order rows: {totals.raw_rows}; latest lines: {totals.retained_rows}; "
            f"order rows for review: {totals.needs_review}"
        )

        corrections, expected_corrections = read_corrections(spark, root / "corrections/finance_corrections.csv")
        assessed = assess_corrections(corrections, versions).persist()
        print("Finance record reconciliation:")
        summary = assessed.groupBy("outcome").agg(
            F.count("*").alias("distinct_records"), F.sum("records").alias("raw_records")
        )
        summary.orderBy("outcome").show(truncate=False)
        counted = summary.agg(F.sum("raw_records")).first()
        if counted is None or (counted[0] or 0) != expected_corrections:
            raise ValueError(f"Finance records do not match CSV count of {expected_corrections}: {counted}")

        # The assessment allows at most one candidate per key, so this join
        # keeps the line count stable and repeats no replacement discounts.
        candidates = assessed.where(F.col("outcome") == "candidate").select(*LINE_KEY, "correct_discount_ghs")
        latest = versions.where(F.col("retained_rows") == 1).join(F.broadcast(candidates), list(LINE_KEY), "left")
        latest = latest.persist()
        if latest.count() != totals.retained_rows:
            raise ValueError("Finance join changed the number of latest order lines")
        show_discount_cases(latest)
        show_revenue_impact(spark, root, latest)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
