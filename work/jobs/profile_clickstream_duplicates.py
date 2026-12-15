"""Reconcile clickstream copies and measure their effect on promotion event counts.

The report is read-only. It simulates counting one row per exact event, prints
the row outcomes by event month, and compares the totals with the raw footers.
"""

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F

from parquet_source import inventory_parquet, read_parquet
from read_clickstream import SOURCE_SCHEMAS
from read_reference import read_products, read_promotions


def group_raw_events(
    spark: SparkSession, era: str, paths: list[Path], predicate: Column | None = None
) -> DataFrame:
    """Keep one row per exact payload and count its delivery records."""
    events = read_parquet(spark, SOURCE_SCHEMAS[era], paths)
    if predicate is not None:
        events = events.where(predicate)
    # Group by every original field, including nulls. The file name is evidence
    # of delivery and must not make otherwise identical events look different.
    return events.withColumn(
        "source_file", F.substring_index(F.input_file_name(), "/clickstream/", -1)
    ).groupBy(*events.columns).agg(
        F.count("*").alias("raw_rows"),
        F.count_if(F.col("source_file").endswith("-resend.parquet")).alias("resend_rows"),
        F.min("source_file").alias("first_source_file"),
    )


def normalized_event_type() -> Column:
    """Map both storefronts' labels to the names used in promotion reporting."""
    return (
        F.when(F.col("event_type") == "page_view", "view")
        .when(F.col("event_type") == "add_to_cart", "cart_add")
        .otherwise(F.col("event_type"))
    )


def payload_counts(spark: SparkSession, era: str, paths: list[Path]) -> DataFrame:
    """Project grouped raw payloads onto the diagnostic columns."""
    return group_raw_events(spark, era, paths).select(
        F.lit(era).alias("era"),
        "event_id",
        "product_id",
        # Translate labels only after comparing the original event details.
        normalized_event_type().alias("event_type"),
        # The calendar uses Ghana local time (UTC+00). The Spark session uses UTC.
        F.col("event_ts").cast("timestamp_ntz").alias("event_local"),
        "raw_rows",
        "resend_rows",
    )


def classify_payloads(payloads: DataFrame) -> DataFrame:
    """Assign counts for retained, duplicate, conflicting, and missing-ID rows."""
    has_id = F.col("event_id").isNotNull() & (F.trim("event_id") != "")
    # A repeated ID with different payloads, including across eras, needs review.
    versions = F.when(has_id, F.count("*").over(Window.partitionBy("event_id")))
    # Use the clock of the event itself. A resend can arrive on a later day or
    # even in a different month, but it still belongs to the original period.
    return (
        payloads.withColumn("versions", versions)
        .withColumn("event_month", F.date_format("event_local", "yyyy-MM"))
        .withColumn("retained_rows", F.when(F.col("versions") == 1, 1).otherwise(0))
        .withColumn("extra_copies", F.when(
            F.col("versions") == 1, F.col("raw_rows") - 1
        ).otherwise(0))
        .withColumn("conflict_rows", F.when(F.col("versions") > 1, F.col("raw_rows")).otherwise(0))
        .withColumn("missing_id_rows", F.when(~has_id, F.col("raw_rows")).otherwise(0))
        .withColumn("resend_rows_with_original", F.when(
            F.col("raw_rows") > F.col("resend_rows"), F.col("resend_rows")
        ).otherwise(0))
    )


def show_promotion_impact(spark: SparkSession, root: Path, classified: DataFrame) -> None:
    """Count the extra event rows that would inflate each promotion's metrics."""
    # The readers validate lookup keys before a join can multiply event rows.
    products, _ = read_products(spark, root / "reference/products.parquet")
    promotions, _ = read_promotions(spark, root / "reference/promotions.csv")

    events = classified.where(F.col("event_type").isin("view", "cart_add", "purchase"))
    categories = F.broadcast(products.select("product_id", "category"))
    events = events.join(categories, "product_id", "left")
    events = events.withColumnRenamed("category", "product_category")
    # Count category-wide events, or all events for ALL. A boundary event belongs
    # to the window that starts at its timestamp, never the one that just ended.
    window_match = (
        (events.event_local >= promotions.starts_at_local)
        & (events.event_local < promotions.ends_at_local)
        & ((promotions.category == "ALL") | (events.product_category == promotions.category))
    )
    # Each grouped payload carries a row count, so the sums recreate the raw
    # report without having to expand each copy back into a separate row.
    impact = events.join(F.broadcast(promotions), window_match).groupBy(
        "promo_code", "event_type"
    ).agg(
        F.sum("raw_rows").alias("raw_count"),
        F.sum("extra_copies").alias("extra_copies"),
    ).where(F.col("extra_copies") > 0).withColumn(
        "after_removing_copies", F.col("raw_count") - F.col("extra_copies")
    )
    print("Extra event counts across promotion windows:")
    impact.groupBy("event_type").agg(
        F.sum("extra_copies").alias("extra_copies"),
        F.count_distinct("promo_code").alias("affected_promotions"),
    ).orderBy("event_type").show()
    print("Largest promotion count changes (up to 15 promotion and event-type pairs):")
    impact.orderBy(F.desc("extra_copies"), "promo_code", "event_type").show(15)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    root: Path = parser.parse_args().export_dir
    files, expected_rows = inventory_parquet(root / "clickstream", "clickstream", SOURCE_SCHEMAS)
    spark = (
        SparkSession.builder.appName("lab5a-profile-clickstream-duplicates")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        eras = iter(payload_counts(spark, era, paths) for era, paths in files.items() if paths)
        payloads = next(eras)
        for frame in eras:
            payloads = payloads.unionByName(frame)
        # Several checks reuse the same grouped events and ID comparison.
        classified = classify_payloads(payloads).persist()

        outcomes = ("retained_rows", "extra_copies", "conflict_rows", "missing_id_rows")
        totals = ("raw_rows", *outcomes, "resend_rows", "resend_rows_with_original")
        summaries = classified.groupBy("era", "event_month").agg(
            *[F.sum(name).alias(name) for name in totals]
        )
        print("Clickstream reconciliation by event month:")
        summaries.orderBy("era", "event_month").show(100, truncate=False)
        print("Clickstream reconciliation by era:")
        # Verify the raw footer total per era and every month's allocation.
        # A mismatch in one month must not offset a mismatch in another.
        month_mismatch = F.col("raw_rows") != F.expr(" + ".join(outcomes))
        era_totals = summaries.groupBy("era").agg(
            *[F.sum(name).alias(name) for name in totals],
            F.count_if(month_mismatch).alias("unbalanced_months"),
        )
        for row in era_totals.collect():
            print(row.asDict())
            if row.raw_rows != expected_rows[row.era] or row.unbalanced_months:
                raise ValueError(f"Clickstream reconciliation failed for {row.era}")
        print("Exact extra copies by event type:")
        classified.where(F.col("extra_copies") > 0).groupBy("event_type").agg(
            F.sum("extra_copies").alias("extra_copies")
        ).orderBy("event_type").show(truncate=False)
        show_promotion_impact(spark, root, classified)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
