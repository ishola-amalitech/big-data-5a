"""Publish promotion and prior-week metrics from pinned cohort Iceberg snapshots.

Read the validated promotion calendar and curated events and order lines.
Compare each sale with an eligible window exactly one week earlier.
Verify the committed report against the calculated rows before exiting.
"""

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, functions as F

from iceberg_tables import history_namespace, read_current_snapshot, write_monthly_table
from read_reference import read_promotions


# The supplied generator covers these days at every scale. Use its declared
# coverage so an absent history day never masquerades as a zero-activity day.
HISTORY_START = "2024-10-01 00:00:00"
HISTORY_END = "2026-10-01 00:00:00"
CUTOVER_START = "2025-07-12 00:00:00"
CUTOVER_END = "2025-07-14 00:00:00"
EVENT_METRICS = {"views": "view", "cart_adds": "cart_add", "purchases": "purchase"}
METRICS = (*EVENT_METRICS, "orders", "revenue_ghs")
WINDOW_KEY = ("promo_code", "window_kind")
BASELINE_METHOD = "prior_week"


def promotion_measures(report: DataFrame) -> DataFrame:
    """Project comparable report values across old and new snapshot labels."""
    # The older label described the status of the same rule. Normalize it
    # for verification while preserving the archived snapshot and any
    # genuinely different baseline method.
    method = F.col("baseline_method")
    normalized = F.when(method == "prior_week_provisional", BASELINE_METHOD).otherwise(method)
    return report.withColumn("baseline_method", normalized).select(
        *[name for name in report.columns if not name.endswith("_snapshot_id")]
    )


def plan_windows(calendar: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return the comparison decision and the windows eligible for counting."""
    planned = calendar.withColumns({
        "baseline_start": F.expr("starts_at_local - INTERVAL 7 DAYS"),
        "baseline_end": F.expr("ends_at_local - INTERVAL 7 DAYS"),
    })
    candidates = planned.alias("candidate")
    other_sales = calendar.alias("sale")
    # Any sale may affect store traffic, including a sale in another category.
    # Use a semi join so multiple overlapping sales still flag the window once.
    overlaps = candidates.join(
        F.broadcast(other_sales),
        (F.col("candidate.baseline_start") < F.col("sale.ends_at_local"))
        & (F.col("sale.starts_at_local") < F.col("candidate.baseline_end")),
        "left_semi",
    ).select("promo_code", F.lit(True).alias("overlaps_sale"))
    details = planned.join(overlaps, "promo_code", "left").withColumn(
        "baseline_status",
        F.when(
            (F.col("baseline_start") < F.lit(HISTORY_START).cast("timestamp_ntz"))
            | (F.col("baseline_end") > F.lit(HISTORY_END).cast("timestamp_ntz")),
            "outside_history",
        ).when(
            # The generator skips the platform cutover weekend entirely.
            (F.col("baseline_start") < F.lit(CUTOVER_END).cast("timestamp_ntz"))
            & (F.col("baseline_end") > F.lit(CUTOVER_START).cast("timestamp_ntz")),
            "storefront_cutover",
        ).when(F.col("overlaps_sale"), "overlapping_promotion").otherwise("available"),
    ).drop("overlaps_sale")

    def use_window(kind: str, start: str, end: str, rows: DataFrame) -> DataFrame:
        return rows.select(
            "promo_code", F.col("category").alias("window_category"),
            F.lit(kind).alias("window_kind"),
            F.col(start).alias("window_start"), F.col(end).alias("window_end"),
        )

    valid_baselines = details.where(F.col("baseline_status") == "available")
    windows = use_window("promotion", "starts_at_local", "ends_at_local", details).unionByName(
        use_window("baseline", "baseline_start", "baseline_end", valid_baselines)
    )
    # Each covered day appears once per window. Subtract a microsecond so a
    # window ending exactly at midnight does not include the following date.
    dates = F.sequence(F.to_date("window_start"), F.to_date(
        F.expr("window_end - INTERVAL 1 MICROSECOND")
    ))
    return details, windows.withColumn("window_day", F.explode(dates))


def match_windows(rows: DataFrame, windows: DataFrame, clock: str) -> DataFrame:
    """Join activity to the matching day, local time and product category."""
    # The UTC Spark session aligns these timestamps with Ghana local times.
    # Use an equality join by date before checking the exact half-open window.
    activity = rows.withColumn("activity_day", F.to_date(clock)).alias("activity")
    window = F.broadcast(windows).alias("window")
    return activity.join(
        window,
        (F.col("activity.activity_day") == F.col("window.window_day"))
        & (F.col(f"activity.{clock}") >= F.col("window.window_start"))
        & (F.col(f"activity.{clock}") < F.col("window.window_end"))
        & (
            (F.col("window.window_category") == "ALL")
            | (F.col("activity.category") == F.col("window.window_category"))
        ),
    ).select("activity.*", "window.promo_code", "window.window_kind")


def percentage_lift(actual: Column, baseline: Column) -> Column:
    """Return a percentage for a positive baseline, with null for unavailable lift."""
    return F.when(baseline > 0, ((actual - baseline) / baseline * 100)).cast("decimal(24,4)")


def calculate_report(
    details: DataFrame, windows: DataFrame, events: DataFrame, orders: DataFrame
) -> DataFrame:
    """Count events and orders independently, then combine the window totals."""
    event_input = events.where(F.col("event_type").isin(*EVENT_METRICS.values())).select(
        "event_ts", "category", "event_type",
    )
    event_totals = match_windows(event_input, windows, "event_ts").groupBy(*WINDOW_KEY).agg(
        *[F.count_if(F.col("event_type") == label).alias(metric)
          for metric, label in EVENT_METRICS.items()]
    )
    # Keep Adwoa's first-report status rule. Pending and returned lines remain
    # eligible. The current audit comparison uses the recorded discounts.
    line_input = orders.where(F.col("status") != "cancelled").select(
        "order_ts", "category", "order_id", "quantity", "unit_price_ghs", "discount_ghs",
    )
    order_totals = match_windows(line_input, windows, "order_ts").groupBy(*WINDOW_KEY).agg(
        F.count_distinct("order_id").alias("orders"),
        F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
        .alias("revenue_ghs"),
    )
    # Seed every eligible window so a valid window with no activity gets
    # zeroes. Ineligible baseline windows are absent and stay null.
    totals = (
        windows.select(*WINDOW_KEY).distinct()
        .join(event_totals, list(WINDOW_KEY), "left")
        .join(order_totals, list(WINDOW_KEY), "left")
        .fillna(0, subset=list(METRICS))
    )
    # There is exactly one row per window kind, so conditional aggregation
    # puts both windows on one row without recomputing the two activity joins.
    wide = totals.groupBy("promo_code").agg(
        *[
            F.max(F.when(F.col("window_kind") == kind, F.col(metric))).alias(f"{kind}_{metric}")
            for kind in ("promotion", "baseline")
            for metric in METRICS
        ]
    )
    report = details.join(wide, "promo_code", "left")
    for metric in METRICS:
        actual = F.col(f"promotion_{metric}")
        baseline = F.col(f"baseline_{metric}")
        report = report.withColumns({
            f"{metric}_delta": actual - baseline,
            f"{metric}_lift_pct": percentage_lift(actual, baseline),
        })
    return report


def publish_report(spark: SparkSession, root: Path, namespace: str) -> int:
    """Rebuild the report from pinned inputs and return the verified snapshot ID."""
    calendar, expected_rows = read_promotions(spark, root / "reference/promotions.csv")
    if expected_rows == 0:
        raise ValueError("The promotion calendar contains no windows")
    if calendar.where(
        (F.col("starts_at_local") < F.lit(HISTORY_START).cast("timestamp_ntz"))
        | (F.col("ends_at_local") > F.lit(HISTORY_END).cast("timestamp_ntz"))
    ).limit(1).count():
        raise ValueError("A promotion window falls outside the cohort history")
    event_id, events = read_current_snapshot(spark, f"lake.{namespace}.shopper_events")
    order_id, orders = read_current_snapshot(spark, f"lake.{namespace}.order_lines")
    details, windows = plan_windows(calendar)
    report = calculate_report(details, windows, events, orders).withColumns({
        "baseline_method": F.lit(BASELINE_METHOD),
        "order_status_rule": F.lit("exclude_cancelled"),
        "shopper_events_snapshot_id": F.lit(event_id),
        "order_lines_snapshot_id": F.lit(order_id),
    }).persist()
    try:
        counts = report.agg(
            F.count("*").alias("rows"), F.count_distinct("promo_code").alias("codes")
        ).first()
        if counts is None or counts.rows != expected_rows or counts.codes != expected_rows:
            raise ValueError("Report must contain exactly one row for each calendar promotion")
        snapshot, published = write_monthly_table(
            spark, report, namespace, "promotion_performance", "starts_at_local"
        )
        # The report is small enough to compare every column and duplicate
        # multiplicity. Iceberg can reorder columns, so align them first.
        saved = published.select(*report.columns)
        if report.exceptAll(saved).unionByName(saved.exceptAll(report)).limit(1).count():
            raise RuntimeError(f"Promotion report verification failed for snapshot {snapshot}")
        report.groupBy("baseline_status").count().orderBy("baseline_status").show()
        print(f"Verified {expected_rows} promotion rows in snapshot {snapshot}")
        return snapshot
    finally:
        report.unpersist()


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
        SparkSession.builder.appName("lab5a-build-promotion-report")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        publish_report(spark, root, namespace)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
