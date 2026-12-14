"""Link order lines to independent storefront clocks using Spark expressions."""

from pyspark.sql import Column, DataFrame, functions as F


def purchase_clock_evidence(events: DataFrame, timestamp: str) -> DataFrame:
    """Prepare one purchase evidence row per order to avoid multiplying lines."""
    purchases = events.where(
        (F.col("event_type") == "purchase") & F.col("order_id").isNotNull()
    )
    return purchases.groupBy("order_id").agg(
        F.max(timestamp).cast("timestamp_ntz").alias("last_purchase"),
        F.count("*").alias("purchase_rows"),
        F.min("customer_id").alias("min_purchase_customer"),
        F.max("customer_id").alias("max_purchase_customer"),
        F.count_if(
            F.col("customer_id").isNull() | (F.col("customer_id") <= 0)
        ).alias("unusable_purchase_customer_rows"),
    )


def order_customer_number() -> Column:
    """Extract the same numeric customer key from both source ID layouts."""
    return F.regexp_extract("customer_id", r"^C?(\d+)$", 1).try_cast("bigint")


def align_order_clock(orders: DataFrame, evidence: DataFrame) -> DataFrame:
    """Estimate the order time from the observed normal and shifted gap ranges."""
    compared = orders.join(evidence, "order_id", "left").withColumn(
        "gap_seconds", F.timestamp_diff("SECOND", F.col("last_purchase"), F.col("order_ts"))
    )
    gap = F.col("gap_seconds")
    # The regular 5–59 second lag also occurs one hour later on affected app
    # orders. Web and WhatsApp orders keep their recorded time.
    shifted = (F.col("channel") == "app") & gap.between(3605, 3659)
    estimated_time = F.when(shifted, F.expr("order_ts - INTERVAL 1 HOUR")).otherwise(
        F.col("order_ts")
    )
    return compared.withColumn(
        "clock_case",
        F.when(gap.isNull(), "missing event clock")
        .when(shifted, "app clock one hour ahead")
        .when(gap.between(5, 59), "normal gap")
        .otherwise("other gap"),
    ).withColumn("estimated_order_ts", estimated_time)
