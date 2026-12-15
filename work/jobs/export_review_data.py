"""Export aggregate BI views from pinned Iceberg versions without writing tables.

Spark queries daily history, the published promotion report and Finance's audit
snapshots. Streamlit queries the resulting JSON locally. The export contains
no event, customer, order or line identifiers and replaces its predecessor
only after all the reads succeed.
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from build_promotion_report import EVENT_METRICS, promotion_measures
from export_planner_history import publish
from iceberg_tables import read_current_snapshot


# These are the audited full-cohort commits from the Finance evolution report.
# Keep the historical pair independent of subsequent monthly rebuilds.
FINANCE_BEFORE = (8570425457149446590, 3872886016782287889)
FINANCE_AFTER = (4006343571413747813, 7076347793726860559)
PROMOTION_FIELDS = (
    "promo_code", "category", "starts_at_local", "ends_at_local",
    "baseline_start", "baseline_end", "baseline_status",
    "promotion_views", "baseline_views", "promotion_cart_adds", "baseline_cart_adds",
    "promotion_purchases", "baseline_purchases", "promotion_orders", "baseline_orders",
    "promotion_revenue_ghs", "baseline_revenue_ghs", "revenue_ghs_delta",
    "revenue_ghs_lift_pct",
)


def daily_history(events: DataFrame, orders: DataFrame) -> DataFrame:
    """Aggregate each source before joining at Ghana-local day and category."""
    # Count all curated events alongside the promotion funnel event types.
    daily_events = events.groupBy(
        F.to_date("event_ts").alias("day"), F.coalesce("category", F.lit("Unmapped")).alias("category")
    ).agg(
        F.count("*").alias("events"),
        *[F.count_if(F.col("event_type") == label).alias(metric)
          for metric, label in EVENT_METRICS.items()],
    )
    # Revenue follows the promotion report's cancellation policy. Line counts
    # describe the full history. Keep them additive across categories and days.
    daily_orders = orders.groupBy(
        F.to_date("order_ts").alias("day"), F.coalesce("category", F.lit("Unmapped")).alias("category")
    ).agg(
        F.count("*").alias("order_lines"),
        F.sum(
            F.when(F.col("status") != "cancelled",
                   F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
            .otherwise(0)
        ).alias("revenue_ghs"),
    )
    # Retain activity recorded in only one of the two sources.
    return daily_events.join(daily_orders, ["day", "category"], "full").fillna(
        0, subset=["events", *EVENT_METRICS, "order_lines", "revenue_ghs"]
    ).orderBy("day", "category")


def finance_version(
    spark: SparkSession, label: str, order_id: int, report_id: int,
) -> dict[str, object]:
    """Read the historical schema, reason coverage and promotion figures."""
    orders = spark.sql(  # pyright: ignore[reportUnknownMemberType]
        f"SELECT * FROM lake.curated.order_lines VERSION AS OF {order_id}"
    )
    report = spark.sql(  # pyright: ignore[reportUnknownMemberType]
        f"SELECT * FROM lake.curated.promotion_performance VERSION AS OF {report_id}"
    )
    schema = [{"column": field.name, "type": field.dataType.simpleString(), "nullable": field.nullable}
              for field in orders.schema]
    reasons: list[dict[str, object]] = []
    if "correction_reason" in orders.columns:
        # Publish the presence of a reason, keeping Finance's row-level text private.
        groups = orders.groupBy(F.col("correction_reason").isNotNull().alias("has_reason")).agg(
            F.count("*").alias("order_lines")
        )
        reasons = [row.asDict() for row in groups.orderBy("has_reason").collect()]
    return {
        "version": label,
        "order_snapshot": str(order_id),
        "report_snapshot": str(report_id),
        "schema": schema,
        "reason_coverage": reasons,
        "promotions": [row.asDict() for row in report.select(
            "promo_code", "category", "promotion_orders", "promotion_revenue_ghs"
        ).orderBy("promo_code").collect()],
    }


def main() -> None:
    """Read the full-cohort warehouse and publish the demo's aggregate inputs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("/home/jovyan/work/data/review.json"))
    parser.add_argument("--before", type=int, nargs=2, default=FINANCE_BEFORE,
                        metavar=("ORDER_SNAPSHOT", "REPORT_SNAPSHOT"))
    parser.add_argument("--after", type=int, nargs=2, default=FINANCE_AFTER,
                        metavar=("ORDER_SNAPSHOT", "REPORT_SNAPSHOT"))
    args = parser.parse_args()
    output: Path = args.out
    before: tuple[int, int] = tuple(args.before)
    after: tuple[int, int] = tuple(args.after)
    spark = (SparkSession.builder.appName("lab-review-export")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        event_id, events = read_current_snapshot(spark, "lake.curated.shopper_events")
        order_id, orders = read_current_snapshot(spark, "lake.curated.order_lines")
        report_id, report = read_current_snapshot(spark, "lake.curated.promotion_performance")
        history = [row.asDict() for row in daily_history(events, orders).collect()]
        # Read both versions before publishing so a missing audit snapshot
        # cannot replace an existing complete export with partial evidence.
        finance = [
            finance_version(spark, "Before", *before),
            finance_version(spark, "After", *after),
        ]
        promotions = [row.asDict() for row in promotion_measures(report).select(
            *PROMOTION_FIELDS
        ).orderBy("starts_at_local", "promo_code").collect()]
        if not history or not promotions:
            raise ValueError("Curated history or promotion report is empty")
        publish(output, {
            "dataset": "cohort_1 · full history",
            "spark_application": spark.sparkContext.applicationId,
            "event_snapshot": str(event_id),
            "order_snapshot": str(order_id),
            "report_snapshot": str(report_id),
            "history": history,
            "promotions": promotions,
            "finance": finance,
        })
        print(f"Exported {len(history):,} daily category rows and {len(promotions)} promotions "
              f"with two Finance versions to {output}.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
