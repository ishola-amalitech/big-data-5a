"""Apply Finance replacements to Iceberg order lines and refresh the report.

Read the typed correction export, reconcile all requests, verify the merge,
and save a private request audit and the before and after snapshot IDs.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession, functions as F

from build_promotion_report import publish_report
from iceberg_tables import history_namespace, read_current_snapshot, write_monthly_table
from profile_order_discounts import match_correction_requests
from profile_order_line_versions import LINE_KEY
from read_reference import read_corrections


def assess_finance_requests(corrections: DataFrame, orders: DataFrame) -> DataFrame:
    """Classify updates, retries, and requests that require review."""
    # Only inspect keys from the small correction file. Group matched targets
    # so any broken order-line grain produces a review outcome before merging.
    keys = corrections.select(*LINE_KEY).distinct()
    targets = orders.join(F.broadcast(keys), list(LINE_KEY), "left_semi").groupBy(*LINE_KEY).agg(
        (F.count("*") > 1).cast("int").alias("order_needs_review"),
        F.max("discount_ghs").alias("recorded_discount"),
        F.max("correction_reason").alias("recorded_reason"),
        F.max(F.col("quantity") * F.col("unit_price_ghs")).alias("line_gross"),
    )
    assessed = match_correction_requests(corrections, targets)
    valid = F.col("outcome").isin("candidate", "amount already recorded")
    same_amount = F.col("correct_discount_ghs") == F.col("recorded_discount")
    same_reason = F.col("reason").eqNullSafe(F.col("recorded_reason"))
    return assessed.withColumn(
        "outcome",
        F.when(valid & same_amount & same_reason, "already applied")
        # A competing replacement for a line with an existing correction
        # needs a decision from Finance before overwriting the audit reason.
        .when(valid & F.col("recorded_reason").isNotNull(), "existing correction differs")
        .when(valid, "apply")
        .otherwise(F.col("outcome")),
    )


def merge_replacements(spark: SparkSession, table: str, pending: DataFrame) -> None:
    """Assign each validated amount and reason to its matching order line."""
    view = "validated_finance_replacements"
    source = pending.select(*LINE_KEY, "correct_discount_ghs", "reason")
    # Match only existing rows. Set a replacement amount so running the same
    # request twice never adds the discount twice.
    statement = f"""
        MERGE INTO {table} AS target
        USING {view} AS request
        ON target.order_id = request.order_id AND target.line_no = request.line_no
        WHEN MATCHED AND (
            NOT (target.discount_ghs <=> request.correct_discount_ghs)
            OR NOT (target.correction_reason <=> request.reason)
        ) THEN UPDATE SET
            discount_ghs = request.correct_discount_ghs,
            correction_reason = request.reason
    """
    # Use independent staged data. The assessment reads the order table, and
    # this Spark/Iceberg version cannot plan the merge with that self-reference.
    # Local mode shares the private temporary directory with all Spark tasks.
    with TemporaryDirectory(prefix="lab5a-finance-") as scratch:
        path = str(Path(scratch) / "replacements")
        source.write.parquet(path)
        spark.read.schema(source.schema).parquet(path).createOrReplaceTempView(view)
        try:
            spark.sql(statement).collect()  # pyright: ignore[reportUnknownMemberType]
        finally:
            spark.catalog.dropTempView(view)


def save_request_audit(
    spark: SparkSession, namespace: str, requests: DataFrame, request_columns: list[str]
) -> int:
    """Save stable per-request outcomes locally, including rows left for review."""
    audit = requests.select(
        *request_columns,
        (F.col("records") - 1).alias("extra_copies"),
        F.when(F.col("outcome").isin("apply", "already applied"), "applied")
        .otherwise(F.col("outcome")).alias("outcome"),
    )
    table = f"lake.{namespace}.finance_correction_audit"
    if spark.catalog.tableExists(table):
        saved_id, saved = read_current_snapshot(spark, table)
        saved = saved.select(*audit.columns)
        if not audit.exceptAll(saved).unionByName(saved.exceptAll(audit)).limit(1).count():
            return saved_id
    snapshot_id, published = write_monthly_table(
        spark, audit, namespace, "finance_correction_audit", "raised_on"
    )
    saved = published.select(*audit.columns)
    if audit.exceptAll(saved).unionByName(saved.exceptAll(audit)).limit(1).count():
        raise RuntimeError(f"Finance request audit verification failed at snapshot {snapshot_id}")
    return snapshot_id


def apply_finance(spark: SparkSession, root: Path, namespace: str) -> None:
    """Apply a typed Finance batch and bring the report up to the order snapshot."""
    prefix = f"lake.{namespace}"
    table = f"{prefix}.order_lines"
    order_before, _ = read_current_snapshot(spark, table)
    report_before, old_report = read_current_snapshot(spark, f"{prefix}.promotion_performance")
    events_id, _ = read_current_snapshot(spark, f"{prefix}.shopper_events")
    orders = spark.table(table)
    if "correction_reason" not in orders.columns:
        raise ValueError("Run evolve_order_schema.py before applying Finance corrections")

    print(f"Before: order snapshot {order_before}, report snapshot {report_before}")
    corrections, csv_count = read_corrections(spark, root / "corrections/finance_corrections.csv")
    assessed = assess_finance_requests(corrections, orders).persist()
    try:
        summary = assessed.groupBy("outcome").agg(
            F.count("*").alias("requests"), F.sum("records").alias("raw_records")
        ).orderBy("outcome").collect()
        if sum(row.raw_records for row in summary) != csv_count:
            raise ValueError("Finance request outcomes do not reconcile to the input CSV")
        for row in summary:
            print(
                f"{row.outcome}: {row.requests} distinct requests, {row.raw_records} raw records"
            )

        pending_count = sum(row.requests for row in summary if row.outcome == "apply")
        line_count = orders.count()
        if pending_count:
            merge_replacements(spark, table, assessed.where(F.col("outcome") == "apply"))
        order_after, _ = read_current_snapshot(spark, table)
        if (order_after != order_before) != (pending_count > 0):
            raise RuntimeError("The order snapshot did not change as expected")

        # Verify every accepted amount/reason and the overall order-line count.
        applied = assessed.where(F.col("outcome").isin("apply", "already applied"))
        updated = spark.table(table)
        verified = updated.select(*LINE_KEY, "discount_ghs", "correction_reason")
        mismatches = applied.join(verified, list(LINE_KEY), "left").where(
            ~F.col("discount_ghs").eqNullSafe(F.col("correct_discount_ghs"))
            | ~F.col("correction_reason").eqNullSafe(F.col("reason"))
        )
        if mismatches.limit(1).count() or updated.count() != line_count:
            raise RuntimeError(
                f"Finance replacements failed verification at snapshot {order_after}"
            )
        # An empty batch has no requests to publish and leaves any earlier audit intact.
        audit_id = (
            save_request_audit(spark, namespace, assessed, corrections.columns)
            if csv_count else None
        )

        # The order merge can succeed before report publication. Comparing the
        # input snapshot IDs also refreshes a stale report on a retry.
        report_is_stale = old_report.where(
            ~F.col("order_lines_snapshot_id").eqNullSafe(F.lit(order_after))
            | ~F.col("shopper_events_snapshot_id").eqNullSafe(F.lit(events_id))
        ).limit(1).count()
        report_after = publish_report(spark, root, namespace) if report_is_stale else report_before
        print(f"Verified {pending_count} updates across {line_count} order lines")
        print(
            f"After: order snapshot {order_after}, report snapshot {report_after}, audit {audit_id}"
        )
    finally:
        assessed.unpersist()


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
        SparkSession.builder.appName("lab5a-apply-finance-corrections")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        apply_finance(spark, root, namespace)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
