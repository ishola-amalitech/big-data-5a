"""Compare Iceberg layouts on the same recent curated rows.

Pin the last 90 days of order lines and shopper events. Write experimental
tables in a new lab namespace and measure the same queries against each.
Keep the source snapshots and live data files untouched.
"""

import argparse
from datetime import date, timedelta
import json
import re
from time import perf_counter

from pyspark.sql import Column, DataFrame, Row, SparkSession, functions as F
from pyspark.sql.functions.partitioning import days

from build_promotion_report import HISTORY_END
from iceberg_tables import read_current_snapshot


def recent_range(clock: str, start: date, end: date) -> Column:
    """Use timestamp bounds that Iceberg can project to the file specs."""
    return (F.col(clock) >= F.lit(start).cast("timestamp")) & (
        F.col(clock) < F.lit(end).cast("timestamp")
    )


def measure_queries(
    spark: SparkSession, table: str, rows: DataFrame, dataset: str, variant: str, end: date
) -> dict[str, list[Row]]:
    """Time paired queries and tag their Spark jobs for scan-byte evidence."""
    if dataset == "orders":
        clock = "order_ts"
        eligible = rows.where(F.col("status") != "cancelled")
        day = F.to_date(clock).alias("day")
        revenue = F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
        queries = {
            "adwoa_90_days": eligible.groupBy(day, "category").agg(
                F.count_distinct("order_id").alias("orders"), revenue.alias("revenue")
            ),
            "fashion_7_days": eligible.where(
                recent_range(clock, end - timedelta(days=7), end)
                & (F.col("category") == "Fashion")
            ).groupBy(day, "category").agg(
                F.count_distinct("order_id").alias("orders"), revenue.alias("revenue")
            ),
        }
    else:
        # This representative Module 5B lookup reads recent Fashion behavior
        # from the batch tables. It models only the read, not the live workload.
        queries = {
            "recent_shopper_events": rows.where(
                recent_range("event_ts", end - timedelta(days=1), end)
                & (F.col("category") == "Fashion")
            ).groupBy("category", "event_type").count()
        }
    results: dict[str, list[Row]] = {}
    for name, query in queries.items():
        group = f"{dataset}_{variant}_{name}"
        spark.sparkContext.setJobGroup(group, group)
        started = perf_counter()
        results[name] = query.orderBy(*query.columns[:2]).collect()
        elapsed = perf_counter() - started
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", "")
        print("LAYOUT " + json.dumps({
            "kind": "query", "table": table, "dataset": dataset, "variant": variant,
            "query": name, "group": group, "seconds": round(elapsed, 3),
            "result_rows": len(results[name]),
        }), flush=True)
    return results


def write_layout(
    spark: SparkSession, source: DataFrame, table: str, clock: str,
    codec: str, target_bytes: int,
) -> DataFrame:
    """Write the same recent rows with the requested writer properties."""
    started = perf_counter()
    source.writeTo(table).using("iceberg").partitionedBy(days(clock), F.col("category")).tableProperty(
        "write.parquet.compression-codec", codec
    ).tableProperty("write.target-file-size-bytes", str(target_bytes)).create()
    snapshot, rows = read_current_snapshot(spark, table)
    stat = spark.table(f"{table}.files").agg(
        F.count("*").alias("files"),
        F.sum("file_size_in_bytes").alias("bytes"),
        F.sum("record_count").alias("records"),
    ).first()
    if stat is None:
        raise RuntimeError(f"Could not read files for {table}")
    print("LAYOUT " + json.dumps({
        "kind": "rewrite", "table": table, "snapshot": snapshot, "codec": codec,
        "target_file_bytes": target_bytes, "seconds": round(perf_counter() - started, 3),
        **stat.asDict(),
    }), flush=True)
    return rows


def experiment(spark: SparkSession, namespace: str, dataset: str, end: date) -> None:
    """Change partition layout, target size, and codec in distinguishable runs."""
    table, clock = (
        ("order_lines", "order_ts") if dataset == "orders" else ("shopper_events", "event_ts")
    )
    start = end - timedelta(days=90)
    live = f"lake.curated.{table}"
    snapshot, rows = read_current_snapshot(spark, live)
    source = rows.where(recent_range(clock, start, end))
    # A monthly control file can straddle the start date. Count all overlapping
    # files here. Actual projected query bytes come from the task metrics.
    metrics = f"readable_metrics.{clock}"
    files = spark.table(f"{live}.files").where(
        (F.col(f"{metrics}.upper_bound") >= F.lit(start).cast("timestamp"))
        & (F.col(f"{metrics}.lower_bound") < F.lit(end).cast("timestamp"))
    ).agg(
        F.count("*").alias("files"), F.sum("file_size_in_bytes").alias("bytes")
    ).first()
    source_count = source.count()
    print("LAYOUT " + json.dumps({
        "kind": "control", "table": live, "snapshot": snapshot,
        "start": start.isoformat(), "end": end.isoformat(), "records": source_count,
        "overlapping_files": files.files if files else 0,
        "overlapping_file_bytes": files.bytes if files else 0,
    }), flush=True)
    reference = measure_queries(spark, live, source, dataset, "current", end)
    variants = [("daily_zstd", "zstd", 512 * 1024 * 1024)]
    if dataset == "orders":
        variants.extend([
            ("small_zstd", "zstd", 16 * 1024),
            ("daily_snappy", "snappy", 512 * 1024 * 1024),
        ])
    for name, codec, target in variants:
        candidate = f"lake.{namespace}.{dataset}_{name}"
        rebuilt = write_layout(spark, source, candidate, clock, codec, target)
        result = measure_queries(spark, candidate, rebuilt, dataset, name, end)
        if result != reference or rebuilt.count() != source_count:
            raise RuntimeError(f"{candidate} disagrees with source snapshot {snapshot}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", required=True, help="New benchmark_layout_* namespace")
    parser.add_argument("--dataset", choices=("orders", "events", "both"), default="both")
    args = parser.parse_args()
    namespace: str = args.namespace
    if not re.fullmatch(r"benchmark_layout_[a-z0-9_]+", namespace):
        parser.error("use a new benchmark_layout_* namespace")
    spark = (
        SparkSession.builder.appName("lab5a-benchmark-recent-layout")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}", flush=True)
        spark.sql(f"CREATE NAMESPACE lake.{namespace}")  # pyright: ignore[reportUnknownMemberType]
        datasets = ("orders", "events") if args.dataset == "both" else (args.dataset,)
        for dataset in datasets:
            experiment(spark, namespace, dataset, date.fromisoformat(HISTORY_END[:10]))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
