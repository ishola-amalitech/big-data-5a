"""Verify the benchmark rebuild against the existing corrected history."""

import argparse
from datetime import UTC, date, datetime, time

from pyspark.sql import SparkSession, functions as F

from build_promotion_report import promotion_measures
from iceberg_tables import benchmark_namespace, history_namespace, read_current_snapshot
from rebuild_month import during, equal_rows


def main() -> None:
    """Check monthly counts and all promotion measures.

    Compare complete rows within two selected date windows as spot checks.
    Rows outside those windows are covered by monthly counts only.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", type=benchmark_namespace, default="benchmark_curated")
    parser.add_argument("--reference-namespace", type=history_namespace, default="curated")
    # February includes the resend, and March includes the Finance replacements.
    parser.add_argument(
        "--event-window", nargs=2, type=date.fromisoformat,
        default=(date(2026, 2, 1), date(2026, 4, 1)),
        metavar=("START", "END"), help="Shopper-event UTC dates, start inclusive and end exclusive",
    )
    parser.add_argument(
        "--order-window", nargs=2, type=date.fromisoformat,
        default=(date(2026, 3, 1), date(2026, 4, 1)),
        metavar=("START", "END"), help="Order-line UTC dates, start inclusive and end exclusive",
    )
    args = parser.parse_args()
    namespace: str = args.namespace
    reference: str = args.reference_namespace
    event_window: tuple[date, date] = tuple(args.event_window)
    order_window: tuple[date, date] = tuple(args.order_window)
    if namespace == reference:
        parser.error("choose a reference namespace distinct from the benchmark")
    if event_window[0] >= event_window[1] or order_window[0] >= order_window[1]:
        parser.error("each verification window must start before it ends")
    spark = (
        SparkSession.builder.appName("lab5a-verify-curated-benchmark")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}", flush=True)
        ranges = {
            "shopper_events": ("event_ts", event_window),
            "order_lines": ("order_ts", order_window),
        }
        for name, (clock, (start, end)) in ranges.items():
            baseline_id, baseline = read_current_snapshot(spark, f"lake.{reference}.{name}")
            tested_id, tested = read_current_snapshot(spark, f"lake.{namespace}.{name}")
            group = F.date_format(clock, "yyyy-MM").alias("month")
            if not equal_rows(baseline.groupBy(group).count(), tested.groupBy(group).count()):
                raise RuntimeError(f"{name} monthly counts differ")
            predicate = during(
                clock, datetime.combine(start, time.min, UTC), datetime.combine(end, time.min, UTC)
            )
            baseline_sample = baseline.where(predicate)
            if baseline_sample.isEmpty():
                raise RuntimeError(f"{name} has no reference rows in [{start}, {end})")
            if not equal_rows(baseline_sample, tested.where(predicate)):
                raise RuntimeError(f"{name} selected rows differ in [{start}, {end})")
            print(f"{name} {baseline_id} and {tested_id}: month counts and rows in [{start}, {end}) match")

        base_id, base = read_current_snapshot(spark, f"lake.{reference}.promotion_performance")
        comparison_id, comparison = read_current_snapshot(
            spark, f"lake.{namespace}.promotion_performance"
        )
        if not equal_rows(promotion_measures(base), promotion_measures(comparison)):
            raise RuntimeError("The benchmark's promotion results differ")
        print(f"Promotion measures match for snapshots {base_id} and {comparison_id}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
