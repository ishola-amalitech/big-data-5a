"""Check clock alignment, storefront conventions, and source relationships."""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from parquet_source import inventory_parquet, read_parquet
from profile_order_discounts import assess_corrections, show_revenue_impact
from profile_order_line_versions import LINE_KEY, classify_versions, match_promotion_windows
from read_clickstream import SOURCE_SCHEMAS
from read_orders import read_order_lines
from read_reference import read_corrections, read_products, read_promotions


def read_events(spark: SparkSession, root: Path) -> DataFrame:
    """Read a narrow view of events for the remaining read-only checks."""
    files, counts = inventory_parquet(root / "clickstream", "clickstream", SOURCE_SCHEMAS)
    frames: list[DataFrame] = []
    for era, paths in files.items():
        if not paths:
            continue
        # Keep arrival provenance separate from event time. Legacy monthly
        # files have no daily arrival field, so their arrival date is unknown.
        source = read_parquet(spark, SOURCE_SCHEMAS[era], paths)
        filepath = F.input_file_name()
        arrival = F.try_to_date(F.regexp_extract(filepath, r"ingest_date=(\d{4}-\d{2}-\d{2})/", 1))
        # Spark runs in UTC for this profile. Ghana local clock time aligns
        # with UTC; only platform timestamps carry a UTC zone in the source.
        frames.append(source.select(
            F.lit(era).alias("era"),
            "event_type", "customer_id", "product_id", "order_id",
            F.col("event_ts").cast("timestamp_ntz").alias("event_local"),
            arrival.alias("arrival_date"),
            filepath.endswith("-resend.parquet").alias("resend"),
        ))
    events = frames[0]
    for frame in frames[1:]:
        events = events.unionByName(frame)
    events = events.persist()
    if events.count() != sum(counts.values()):
        raise ValueError("Event scan does not match the footer count")

    # Use actual file byte sizes to quantify the workload. Spark task skew
    # and the cost of compacting these files belong to the later benchmarks.
    microbatches = [path for path in files.get("platform", []) if path.name.startswith("mb-")]
    sizes = [path.stat().st_size for path in microbatches]
    if sizes:
        print(f"Microbatch files: {len(sizes)} of {sum(map(len, files.values()))}; "
              f"bytes min/mean/max: {min(sizes)}/{sum(sizes) / len(sizes):.0f}/{max(sizes)}")
    return events


def show_event_checks(spark: SparkSession, root: Path, events: DataFrame) -> None:
    """Measure label differences and check valid anonymous or delayed events."""
    print("Raw clickstream counts by era and event type:")
    events.groupBy("era", "event_type").agg(
        F.count("*").alias("rows"),
        F.count_if(F.col("customer_id").isNull()).alias("null_customer"),
        F.count_if(F.col("customer_id") == 0).alias("zero_customer"),
        F.count_if(F.col("product_id").isNull()).alias("no_product"),
        F.min("event_local").alias("first_event"),
        F.max("event_local").alias("last_event"),
    ).orderBy("era", "event_type").show(truncate=False)

    # A resend is a known duplicate delivery. Count it separately so the
    # delay distribution for regular arrivals reflects actual late files.
    dated = events.where(F.col("arrival_date").isNotNull())
    event_date = F.to_date("event_local")
    print("Platform arrival vs event dates:")
    dated.groupBy("resend").agg(
        F.count("*").alias("rows"),
        F.count_if(F.col("arrival_date") > event_date).alias("later_day"),
        F.count_if(F.trunc("arrival_date", "month") > F.trunc(event_date, "month")).alias("later_month"),
        F.count_if(F.col("arrival_date") < event_date).alias("earlier_day"),
    ).orderBy("resend").show()

    print("Top product frequencies among raw events with a product ID:")
    events.where(F.col("product_id").isNotNull()).groupBy("product_id").count().orderBy(
        F.desc("count"), "product_id"
    ).show(3)

    # Isolate the effect of labels by holding raw rows, product matching, and
    # event times fixed in both counts. Resend duplicates are a separate finding.
    views_and_carts = events.where(F.col("event_type").isin("page_view", "view", "cart_add", "add_to_cart"))
    print("Largest promotion-window counts missed by legacy-only event labels:")
    (
        match_promotion_windows(spark, root, views_and_carts, timestamp="event_local")
        .groupBy("promotion").agg(
            F.count_if(F.col("event_type") == "page_view").alias("legacy_views"),
            F.count_if(F.col("event_type") == "view").alias("missed_views"),
            F.count_if(F.col("event_type") == "cart_add").alias("legacy_carts"),
            F.count_if(F.col("event_type") == "add_to_cart").alias("missed_carts"),
        ).orderBy(F.desc("missed_views"), "promotion").show(5)
    )


def compare_order_clocks(orders: DataFrame, events: DataFrame) -> DataFrame:
    """Compare each latest order line with an independent storefront timestamp."""
    # Storefront purchases name their order. Use one evidence row per order
    # so a multi-line order or a resent purchase cannot multiply the join.
    purchases = events.where((F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
    purchase_evidence = purchases.groupBy("order_id").agg(
        F.max("event_local").alias("last_purchase"),
        F.min("customer_id").alias("min_purchase_customer"),
        F.max("customer_id").alias("max_purchase_customer"),
    )
    missing_orders = purchase_evidence.join(orders.select("order_id").distinct(), "order_id", "left_anti")
    print(f"Storefront purchase order IDs missing from latest order lines: {missing_orders.count()}")
    compared = orders.join(purchase_evidence, "order_id", "left").withColumn(
        "gap_seconds", F.timestamp_diff("SECOND", F.col("last_purchase"), F.col("order_ts"))
    )
    # Compare the two customer ID representations via the linked order. Keep
    # the original ID strings in all outputs; this conversion is a check only.
    customer_number = F.regexp_extract("customer_id", r"^C?(\d+)$", 1).try_cast("bigint")
    print("Latest order lines by channel, with customer identity comparison:")
    compared.groupBy("channel").agg(
        F.count("*").alias("lines"),
        F.count_if(F.col("last_purchase").isNull()).alias("no_storefront_purchase"),
        F.count_if((F.col("min_purchase_customer") != customer_number)
                   | (F.col("max_purchase_customer") != customer_number)).alias("customer_mismatch"),
        F.count_if(customer_number.isNull()).alias("unrecognized_customer_id"),
    ).orderBy("channel").show()

    # A second cluster with the same seconds range plus exactly 3,600 seconds
    # provides evidence for an hour shift. Show unusual gaps for review.
    # The estimate only corrects app rows supported by that signature.
    gap = F.col("gap_seconds")
    shifted = (F.col("channel") == "app") & gap.between(3605, 3659)
    return compared.withColumn(
        "clock_case",
        F.when(gap.isNull(), "missing event clock")
        .when(shifted, "app clock one hour ahead")
        .when(gap.between(5, 59), "normal gap")
        .otherwise("other gap"),
    ).withColumn(
        "estimated_order_ts", F.when(shifted, F.expr("order_ts - INTERVAL 1 HOUR")).otherwise(F.col("order_ts"))
    )


def show_order_checks(spark: SparkSession, root: Path, versions: DataFrame, orders: DataFrame) -> None:
    """Recalculate promotion windows with the estimated clock adjustment."""
    print("Order clock evidence by channel and gap:")
    orders.groupBy("clock_case", "channel").agg(
        F.count("*").alias("lines"),
        F.count_distinct("order_id").alias("orders"),
        F.min("gap_seconds").alias("min_gap_s"),
        F.max("gap_seconds").alias("max_gap_s"),
        F.min(F.to_date("estimated_order_ts")).alias("first_estimated_day"),
        F.max(F.to_date("estimated_order_ts")).alias("last_estimated_day"),
        F.count_if(F.to_date("order_ts") != F.to_date("estimated_order_ts")).alias("moved_to_other_day"),
        F.count_if(F.trunc("order_ts", "month") != F.trunc("estimated_order_ts", "month")).alias("moved_to_other_month"),
    ).orderBy("clock_case", "channel").show(truncate=False)

    print("Largest customers by the number of lines with 20+ units:")
    orders.where(F.col("quantity") >= 20).groupBy("customer_id").agg(
        F.count("*").alias("lines"), F.count_distinct("order_id").alias("orders"),
        F.max("quantity").alias("max_quantity"),
    ).orderBy(F.desc("lines"), "customer_id").show(5)

    # Run both versions of the same window join and revenue formula. The clock
    # change can move orders in either direction at window boundaries.
    def promotion_totals(timestamp: str, label: str) -> DataFrame:
        eligible = match_promotion_windows(spark, root, orders, timestamp).where(F.col("status") != "cancelled")
        return eligible.groupBy("promotion").agg(
            F.count_distinct("order_id").alias(f"{label}_orders"),
            F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).alias(f"{label}_revenue"),
        )

    impact = promotion_totals("order_ts", "recorded").join(
        promotion_totals("estimated_order_ts", "adjusted"), "promotion", "full"
    ).fillna(0).withColumn("revenue_change", F.col("adjusted_revenue") - F.col("recorded_revenue"))
    changed = impact.where((F.col("recorded_orders") != F.col("adjusted_orders")) | (F.col("revenue_change") != 0))
    print(f"Promotion windows changed by adjusting the order clock: {changed.count()}")
    changed.orderBy(F.desc(F.abs("revenue_change")), "promotion").show(10, truncate=False)

    # Revisit the previous Finance estimate after fixing the window clock.
    corrections, _ = read_corrections(spark, root / "corrections/finance_corrections.csv")
    candidates = assess_corrections(corrections, versions).where(F.col("outcome") == "candidate")
    adjusted = orders.withColumn("order_ts", F.col("estimated_order_ts")).join(
        F.broadcast(candidates.select(*LINE_KEY, "correct_discount_ghs")), list(LINE_KEY), "left"
    )
    show_revenue_impact(spark, root, adjusted)


def show_reference_checks(spark: SparkSession, root: Path, events: DataFrame, orders: DataFrame) -> None:
    """Look for orphans, invalid calendar records, or overlapping windows."""
    products, _ = read_products(spark, root / "reference/products.parquet")
    keys = F.broadcast(products.select("product_id"))
    # A missing event product can be valid, such as a search. A present but
    # unknown key is an orphan, which would disappear in an inner join.
    print("Non-null event product IDs absent from catalogue (rows):",
          events.where(F.col("product_id").isNotNull()).join(keys, "product_id", "left_anti").count())
    print("Latest orders with null or unknown product IDs (rows):",
          orders.join(keys, "product_id", "left_anti").count())
    promotions, _ = read_promotions(spark, root / "reference/promotions.csv")
    heroes = promotions.withColumnRenamed("hero_product_id", "product_id")
    print("Promotions with null or unknown hero product:", heroes.join(keys, "product_id", "left_anti").count())
    print("Promotions with invalid window boundaries:", promotions.where(
        F.col("starts_at_local").isNull() | F.col("ends_at_local").isNull()
        | (F.col("starts_at_local") >= F.col("ends_at_local"))
    ).count())
    a, b = promotions.alias("a"), promotions.alias("b")
    overlaps = a.join(b, (F.col("a.promo_code") < F.col("b.promo_code"))
                      & (F.col("a.starts_at_local") < F.col("b.ends_at_local"))
                      & (F.col("b.starts_at_local") < F.col("a.ends_at_local")))
    print("Pairs of overlapping promotion windows by category:")
    overlaps.select("a.promo_code", "a.category", "b.promo_code", "b.category").show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    root: Path = parser.parse_args().export_dir
    spark = (
        SparkSession.builder.appName("lab5a-profile-export-quality")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        events = read_events(spark, root)
        orders, expected_orders = read_order_lines(spark, root / "orders")
        versions = classify_versions(orders).persist()
        total = versions.agg(F.sum("raw_rows").alias("raw_rows")).first()
        if total is None or total.raw_rows != expected_orders:
            raise ValueError(f"Order scan does not match the footer count: {total}")
        latest = versions.where(F.col("retained_rows") == 1)
        compared = compare_order_clocks(latest, events).persist()
        if compared.count() != latest.count():
            raise ValueError("Joining purchase evidence changed the order-line count")
        show_order_checks(spark, root, versions, compared)
        show_reference_checks(spark, root, events, latest)
        show_event_checks(spark, root, events)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
