"""Rebuild an event-time month, reapply Finance, and refresh affected promotions.

Validate both replacements before writing, preserve files outside the requested
month, and optionally compare the written rows with the incoming full-build
snapshots. All output belongs to the existing Iceberg tables.
"""

import argparse
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, functions as F

from apply_finance_corrections import assess_finance_requests
from build_order_lines import (
    prepare_latest_lines,
    reconcile_versions,
    select_curated_columns,
    validate_latest_lines,
)
from build_promotion_report import HISTORY_END, HISTORY_START, calculate_report, plan_windows
from build_shopper_events import check_reconciliation, prepare_events, select_curated_events
from iceberg_tables import history_namespace, read_current_snapshot
from parquet_source import inventory_parquet, read_parquet
from profile_order_line_versions import LINE_KEY, classify_versions
from read_clickstream import SOURCE_SCHEMAS
from read_orders import read_order_lines
from read_reference import read_corrections, read_products, read_promotions


def during(column: str, start: datetime, end: datetime) -> Column:
    """Use the same inclusive start and exclusive end for reads and writes."""
    return (F.col(column) >= F.lit(start)) & (F.col(column) < F.lit(end))


def parse_month(text: str) -> tuple[datetime, datetime]:
    """Limit month rebuilds to the generator's complete history months."""
    start = datetime.strptime(text, "%Y-%m").replace(tzinfo=UTC)
    if start.strftime("%Y-%m") != text:
        raise ValueError("Use YYYY-MM for the month")
    end = (start + timedelta(days=32)).replace(day=1)
    if text < HISTORY_START[:7] or end.strftime("%Y-%m-%d") > HISTORY_END[:10]:
        raise ValueError("The requested month is outside the completed cohort history")
    return start, end


def rebuild_events(
    spark: SparkSession, root: Path, products: DataFrame, start: datetime, end: datetime
) -> DataFrame:
    """Read timestamp-relevant deliveries, including the order-clock boundary."""
    # The maximum observed order shift is one hour and the purchase can
    # precede the recorded clock. Keep boundary evidence on both sides;
    # only rows within the requested month are later written to Iceberg.
    lower, upper = start - timedelta(hours=1), end + timedelta(hours=1)
    files, _ = inventory_parquet(
        root / "clickstream", "clickstream", SOURCE_SCHEMAS,
        time_range=("event_ts", lower, upper),
    )
    valid_range = during("event_ts", lower, upper) | F.col("event_ts").isNull()
    count = sum(map(len, files.values()))
    print(f"Selected {count} clickstream delivery files from footer bounds")
    expected_counts = {
        era: read_parquet(spark, SOURCE_SCHEMAS[era], paths).where(valid_range).count()
        if paths else 0
        for era, paths in files.items()
    }
    if not sum(expected_counts.values()):
        raise ValueError("No raw clickstream rows were found for this month")
    checked = prepare_events(spark, files, valid_range).join(
        F.broadcast(products.select("product_id", "category")), "product_id", "left"
    ).persist(StorageLevel.DISK_ONLY)
    try:
        check_reconciliation(checked, expected_counts)
        events = select_curated_events(checked).persist(StorageLevel.DISK_ONLY)
        events.count()
        return events
    finally:
        checked.unpersist()


def rebuild_orders(
    spark: SparkSession,
    root: Path,
    products: DataFrame,
    events: DataFrame,
    start: datetime,
    end: datetime,
) -> DataFrame:
    """Keep all export versions of likely lines, correct clocks, and apply Finance."""
    raw, _ = read_order_lines(spark, root / "orders")
    # An order recorded just beyond month-end may shift into this month.
    # Match candidate keys back to all export dates before selecting the
    # latest version, so a later export can still supersede a version.
    keys = raw.where(during("order_ts", start, end + timedelta(hours=1))).select(
        *LINE_KEY
    ).distinct()
    source = raw.join(keys, list(LINE_KEY), "left_semi").persist(StorageLevel.DISK_ONLY)
    versions = classify_versions(source).persist(StorageLevel.DISK_ONLY)
    checked: DataFrame | None = None
    try:
        count = reconcile_versions(versions, source.count())
        checked = prepare_latest_lines(versions, products, events).persist(StorageLevel.DISK_ONLY)
        validate_latest_lines(checked, count)
        month = select_curated_columns(checked).where(during("order_ts", start, end))
        month = month.withColumn("correction_reason", F.lit(None).cast("string"))
        corrections, raw_finance = read_corrections(
            spark, root / "corrections/finance_corrections.csv"
        )
        assessment = assess_finance_requests(corrections, month).persist()
        try:
            classified = assessment.agg(F.sum("records").alias("records")).first()
            if classified is None or (classified.records or 0) != raw_finance:
                raise ValueError("Finance requests did not reconcile against rebuilt order lines")
            # Requests for other months remain outside the write. The full
            # Finance audit records unmatched and rejected requests globally.
            approved = assessment.where(F.col("outcome") == "apply").select(
                *LINE_KEY, "correct_discount_ghs", "reason",
            )
            rebuilt = month.join(F.broadcast(approved), list(LINE_KEY), "left").withColumns({
                "discount_ghs": F.coalesce("correct_discount_ghs", "discount_ghs"),
                "correction_reason": F.col("reason"),
            }).drop("correct_discount_ghs", "reason").persist(StorageLevel.DISK_ONLY)
            audit = rebuilt.agg(
                F.count("*").alias("lines"),
                F.count_distinct(F.struct(*LINE_KEY)).alias("keys"),
                F.count("correction_reason").alias("corrections"),
            ).first()
            if audit is None or audit.lines == 0 or audit.lines != audit.keys:
                raise ValueError("Rebuilt month has missing or duplicate order lines")
            print(
                f"Rebuilt {audit.lines} order lines with {audit.corrections} Finance corrections"
            )
            return rebuilt
        finally:
            assessment.unpersist()
    finally:
        if checked is not None:
            checked.unpersist()
        versions.unpersist()
        source.unpersist()


def outside_files(
    spark: SparkSession, table: str, clock: str, start: datetime, end: datetime
) -> dict[str, tuple[int, int, int]]:
    """Record unchanged file identities and reject files spanning the boundary."""
    files = spark.table(f"{table}.files").select(
        "file_path", "record_count", "file_size_in_bytes", "spec_id",
        F.col(f"readable_metrics.{clock}.lower_bound").alias("first"),
        F.col(f"readable_metrics.{clock}.upper_bound").alias("last"),
    )
    before = F.col("last") < F.lit(start)
    after = F.col("first") >= F.lit(end)
    inside = (F.col("first") >= F.lit(start)) & (F.col("last") < F.lit(end))
    # The monthly and daily specs both keep each data file wholly inside
    # or outside a calendar month. Fail safely if the actual files disagree.
    entries = files.withColumns({"outside": before | after, "inside": inside}).collect()
    if any(not entry.outside and not entry.inside for entry in entries):
        raise ValueError(f"{table} has files with missing bounds or spanning the requested month")
    return {
        entry.file_path: (entry.record_count, entry.file_size_in_bytes, entry.spec_id)
        for entry in entries
        if entry.outside
    }


def equal_rows(left: DataFrame, right: DataFrame) -> bool:
    """Compare complete row values and multiplicities with one grouped difference."""
    same_columns = right.select(*left.columns)
    counts = left.withColumn("_row_delta", F.lit(1)).unionByName(
        same_columns.withColumn("_row_delta", F.lit(-1))
    ).groupBy(*left.columns).agg(F.sum("_row_delta").alias("_row_delta"))
    return not counts.where(F.col("_row_delta") != 0).limit(1).count()


def replace_month(
    spark: SparkSession,
    table: str,
    rows: DataFrame,
    clock: str,
    start: datetime,
    end: datetime,
    verify_against_current: bool,
) -> None:
    """Commit an explicit month overwrite and check the excluded files."""
    snapshot, before = read_current_snapshot(spark, table)
    predicate = during(clock, start, end)
    guard = outside_files(spark, table, clock, start, end)
    count = rows.count()
    if not count or rows.where(~predicate | F.col(clock).isNull()).limit(1).count():
        raise ValueError(f"{table} replacement is empty or contains an out-of-scope timestamp")
    # The write predicate has fixed dates across both Iceberg specs. A dynamic
    # overwrite would target whichever day/category partitions the batch has.
    rows.writeTo(table).overwrite(predicate)
    after_id, after = read_current_snapshot(spark, table)
    if guard != outside_files(spark, table, clock, start, end):
        raise RuntimeError(f"{table} files outside the month changed")
    if after.where(predicate).count() != count:
        raise RuntimeError(f"{table} committed month count did not match")
    if verify_against_current:
        started = perf_counter()
        matches = equal_rows(before.where(predicate), after.where(predicate))
        print(f"MONTH_REFERENCE {table} {perf_counter() - started:.3f}")
        if not matches:
            raise RuntimeError(f"{table} month differs from reference snapshot {snapshot}")
    print(
        f"{table}: {snapshot} -> {after_id}, {count} month rows, "
        f"{len(guard)} unchanged files outside the month"
    )


def refresh_promotions(
    spark: SparkSession,
    root: Path,
    namespace: str,
    start: datetime,
    end: datetime,
    verify_against_current: bool,
) -> None:
    """Recompute sales whose promotion or usable baseline touches the rebuilt month."""
    calendar, _ = read_promotions(spark, root / "reference/promotions.csv")
    details, windows = plan_windows(calendar)
    affected = windows.where(
        (F.col("window_start") < F.lit(end)) & (F.col("window_end") > F.lit(start))
    ).select("promo_code").distinct()
    selected = windows.join(affected, "promo_code", "left_semi")
    selected_details = details.join(affected, "promo_code", "left_semi")
    times = selected.select("window_start", "window_end").distinct().collect()
    if not times:
        print("No promotion or baseline windows overlap the rebuilt month")
        return
    prefix = f"lake.{namespace}"
    event_id, events = read_current_snapshot(spark, f"{prefix}.shopper_events")
    order_id, orders = read_current_snapshot(spark, f"{prefix}.order_lines")

    def relevant(rows: DataFrame, clock: str) -> DataFrame:
        # A report can depend on days in other months. Use the complete sale
        # and ordinary-day windows, with predicates Iceberg can push to files.
        keep = F.lit(False)
        for row in times:
            keep = keep | during(
                clock,
                row.window_start.replace(tzinfo=UTC),
                row.window_end.replace(tzinfo=UTC),
            )
        return rows.where(keep)

    report = calculate_report(
        selected_details, selected, relevant(events, "event_ts"), relevant(orders, "order_ts")
    ).withColumns({
        "baseline_method": F.lit("prior_week_provisional"),
        "order_status_rule": F.lit("exclude_cancelled"),
        "shopper_events_snapshot_id": F.lit(event_id),
        "order_lines_snapshot_id": F.lit(order_id),
    })
    # Only aggregate results cross to the driver. Materializing this small
    # batch separates it from Iceberg before the scoped merge.
    updates = report.collect()
    codes = sorted({row.promo_code for row in updates})
    if len(updates) != len(codes) or len(codes) != affected.count():
        raise ValueError("Scoped report did not produce one row per affected promotion")
    table = f"{prefix}.promotion_performance"
    old_id, before = read_current_snapshot(spark, table)
    target = F.col("promo_code").isin(*codes)
    if before.where(target).count() != len(codes):
        raise ValueError("Build the complete promotion report before running a month refresh")
    staged = spark.createDataFrame(updates, report.schema)
    staged.createOrReplaceTempView("month_promotion_updates")
    sql = f"""
        MERGE INTO {table} AS report USING month_promotion_updates AS updates
        ON report.promo_code = updates.promo_code
        WHEN MATCHED THEN UPDATE SET *
    """
    try:
        spark.sql(sql).collect()  # pyright: ignore[reportUnknownMemberType]
    finally:
        spark.catalog.dropTempView("month_promotion_updates")
    after_id, after = read_current_snapshot(spark, table)
    if (
        not equal_rows(staged, after.where(target))
        or not equal_rows(before.where(~target), after.where(~target))
    ):
        raise RuntimeError("Scoped promotion refresh failed snapshot verification")
    if verify_against_current:
        started = perf_counter()
        metrics = [name for name in before.columns if not name.endswith("_snapshot_id")]
        unchanged = equal_rows(
            before.where(target).select(*metrics), after.where(target).select(*metrics)
        )
        if not unchanged:
            raise RuntimeError("Rebuilt promotion measures differ from the full-build reference")
        print(f"MONTH_REFERENCE {table} {perf_counter() - started:.3f}")
    print(f"{table}: {old_id} -> {after_id}, refreshed {', '.join(codes)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    parser.add_argument("--namespace", required=True, type=history_namespace)
    parser.add_argument("--month", required=True, metavar="YYYY-MM")
    parser.add_argument("--verify-against-current", action="store_true")
    args = parser.parse_args()
    root: Path = args.export_dir
    namespace: str = args.namespace
    try:
        start, end = parse_month(args.month)
    except ValueError as error:
        parser.error(str(error))
    if namespace.startswith("recovery_"):
        # A drill can use the immutable development export or its isolated
        # fixture for a changed delivery. Only scratch tables are writable.
        source = root.resolve()
        if source != Path("/home/jovyan/data/cohort_1-dev-002") and not source.is_relative_to(
            Path("/home/jovyan/lake/recovery-fixtures") / namespace
        ):
            parser.error("a recovery namespace requires the development export or its own fixture")
    elif namespace != "development" and root.resolve() != Path("/home/jovyan/data/history"):
        parser.error("this namespace requires the full export at /home/jovyan/data/history")
    spark = (
        SparkSession.builder.appName("lab5a-rebuild-month")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        for setting, default in (
            ("spark.lab5a.event_grouping", "payload_then_id"),
            ("spark.sql.shuffle.partitions", "200"),
            ("spark.sql.adaptive.enabled", "true"),
            ("spark.sql.files.maxPartitionBytes", "128MB"),
        ):
            print(f"MONTH_SETTING {setting}={spark.conf.get(setting, default)}", flush=True)
        prefix = f"lake.{namespace}"
        names = ("shopper_events", "order_lines", "promotion_performance")
        before = {name: read_current_snapshot(spark, f"{prefix}.{name}")[0] for name in names}
        context = {
            "namespace": namespace, "month": args.month, "cohort": os.environ.get("COHORT"),
            "export": str(root), "application": spark.sparkContext.applicationId,
        }
        print("MONTH_STARTED " + json.dumps({**context, "snapshots": before}), flush=True)
        # Fail before writing any table if either history table contains files
        # that cannot be isolated by the requested month.
        outside_files(spark, f"{prefix}.shopper_events", "event_ts", start, end)
        outside_files(spark, f"{prefix}.order_lines", "order_ts", start, end)
        products, _ = read_products(spark, root / "reference/products.parquet")
        started = perf_counter()
        events = rebuild_events(spark, root, products, start, end)
        print(f"MONTH_PHASE prepare_events {perf_counter() - started:.3f}", flush=True)
        started = perf_counter()
        orders = rebuild_orders(spark, root, products, events, start, end)
        print(f"MONTH_PHASE prepare_orders {perf_counter() - started:.3f}", flush=True)
        started = perf_counter()
        replace_month(
            spark, f"{prefix}.shopper_events", events.where(during("event_ts", start, end)),
            "event_ts", start, end, args.verify_against_current,
        )
        events.unpersist()
        print(f"MONTH_PHASE publish_events {perf_counter() - started:.3f}", flush=True)
        started = perf_counter()
        replace_month(
            spark, f"{prefix}.order_lines", orders, "order_ts", start, end,
            args.verify_against_current,
        )
        orders.unpersist()
        print(f"MONTH_PHASE publish_orders {perf_counter() - started:.3f}", flush=True)
        started = perf_counter()
        refresh_promotions(spark, root, namespace, start, end, args.verify_against_current)
        print(f"MONTH_PHASE refresh_promotions {perf_counter() - started:.3f}", flush=True)
        # Emit a completion record only after every phase and its checks pass.
        after = {name: read_current_snapshot(spark, f"{prefix}.{name}")[0] for name in names}
        print("MONTH_COMPLETED " + json.dumps({**context, "snapshots": after}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
