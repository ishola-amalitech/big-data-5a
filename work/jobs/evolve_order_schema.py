"""Add a nullable Finance correction reason to existing Iceberg order lines.

Check the order and promotion snapshots before and after the schema change.
Compare the order file entries and read the same saved promotion figure to
verify the change can be deployed before Finance updates any discounts.
"""

import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType

from iceberg_tables import history_namespace, live_files, read_current_snapshot


def add_correction_reason(spark: SparkSession, namespace: str) -> None:
    """Evolve the current schema without replacing rows or promotion results."""
    orders_table = f"lake.{namespace}.order_lines"
    report_table = f"lake.{namespace}.promotion_performance"
    order_id, original_orders = read_current_snapshot(spark, orders_table)
    report_id, original_report = read_current_snapshot(spark, report_table)
    # Check both prerequisites before committing the metadata change. The
    # existing report is the reference against which Finance will compare.
    example = original_report.where(F.col("promo_code") == "FS2603A").select(
        "order_lines_snapshot_id", "promotion_revenue_ghs"
    ).first()
    if example is None or example.order_lines_snapshot_id != order_id:
        raise ValueError(f"{report_table} must have an FS2603A row for order snapshot {order_id}")
    files_before = live_files(spark, orders_table)
    if not files_before:
        raise ValueError(f"{orders_table} has no committed files to verify")
    print(f"Before: orders snapshot {order_id}, report snapshot {report_id}")

    field_name = "correction_reason"
    added = field_name not in spark.table(orders_table).schema.fieldNames()
    if added:
        # Null represents an order line without an applied Finance request.
        # The addition commits Iceberg schema metadata without writing data files.
        ddl = f"ALTER TABLE {orders_table} ADD COLUMN {field_name} STRING"
        spark.sql(ddl)  # pyright: ignore[reportUnknownMemberType]

    current_orders = spark.table(orders_table)
    field = current_orders.schema[field_name]
    if not isinstance(field.dataType, StringType) or not field.nullable:
        raise ValueError(f"{orders_table}.{field_name} must be nullable STRING")
    # On the initial migration, existing files must read as null for the
    # new field. A later retry can also encounter genuinely corrected lines.
    if added and current_orders.where(F.col(field_name).isNotNull()).limit(1).count():
        raise RuntimeError(f"{orders_table}.{field_name} should initially be null")
    saved_order_id, _ = read_current_snapshot(spark, orders_table)
    saved_report_id, _ = read_current_snapshot(spark, report_table)
    if saved_order_id != order_id or saved_report_id != report_id:
        raise RuntimeError("A data snapshot changed during schema evolution")
    if live_files(spark, orders_table) != files_before:
        raise RuntimeError("Order file entries changed during schema evolution")
    # Exercise a query against the pinned old version after the schema commit.
    if original_orders.where(F.col("discount_ghs").isNotNull()).limit(1).count() != 1:
        raise RuntimeError(f"Could not verify saved order snapshot {order_id}")
    saved_example = original_report.where(F.col("promo_code") == "FS2603A").select(
        "order_lines_snapshot_id", "promotion_revenue_ghs"
    ).first()
    if saved_example != example:
        raise RuntimeError(f"Report snapshot {report_id} failed the before-figure check")
    print(f"{orders_table}.{field_name} {'added' if added else 'already present'}")
    print(f"Verified both snapshot IDs and {len(files_before)} unchanged order file entries")
    print(f"FS2603A before-correction revenue (GHS): {example.promotion_revenue_ghs}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", required=True, type=history_namespace)
    args = parser.parse_args()
    namespace: str = args.namespace
    spark = SparkSession.builder.appName("lab5a-evolve-order-schema").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}")
        add_correction_reason(spark, namespace)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
