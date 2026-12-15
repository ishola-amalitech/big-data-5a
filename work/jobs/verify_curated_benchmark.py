"""Verify the benchmark rebuild against the existing corrected history."""

import argparse
from datetime import UTC, datetime

from pyspark.sql import SparkSession, functions as F

from iceberg_tables import history_namespace, read_current_snapshot
from rebuild_month import during, equal_rows


def main() -> None:
    """Check all month counts, selected full rows, and all promotion metrics."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", type=history_namespace, default="benchmark_curated")
    namespace: str = parser.parse_args().namespace
    if not namespace.startswith("benchmark_curated"):
        parser.error("choose the benchmark namespace used for the scratch full rebuild")
    spark = (
        SparkSession.builder.appName("lab5a-verify-curated-benchmark")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}", flush=True)
        ranges = {
            # February exercises the resend and March includes Finance orders.
            "shopper_events": ("event_ts", datetime(2026, 2, 1, tzinfo=UTC),
                               datetime(2026, 4, 1, tzinfo=UTC)),
            "order_lines": ("order_ts", datetime(2026, 3, 1, tzinfo=UTC),
                            datetime(2026, 4, 1, tzinfo=UTC)),
        }
        for name, (clock, start, end) in ranges.items():
            baseline_id, baseline = read_current_snapshot(spark, f"lake.curated.{name}")
            tested_id, tested = read_current_snapshot(spark, f"lake.{namespace}.{name}")
            group = F.date_format(clock, "yyyy-MM").alias("month")
            if not equal_rows(baseline.groupBy(group).count(), tested.groupBy(group).count()):
                raise RuntimeError(f"{name} monthly counts differ")
            predicate = during(clock, start, end)
            if not equal_rows(baseline.where(predicate), tested.where(predicate)):
                raise RuntimeError(f"{name} selected rows differ")
            print(f"{name} {baseline_id} and {tested_id}: month counts and sampled rows match")

        base_id, base = read_current_snapshot(spark, "lake.curated.promotion_performance")
        comparison_id, comparison = read_current_snapshot(
            spark, f"lake.{namespace}.promotion_performance"
        )
        measures = [name for name in base.columns if not name.endswith("_snapshot_id")]
        if not equal_rows(base.select(*measures), comparison.select(*measures)):
            raise RuntimeError("The benchmark's promotion results differ")
        print(f"Promotion measures match for snapshots {base_id} and {comparison_id}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
