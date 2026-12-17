"""Inspect raw order-line Parquet files using the two known customer ID layouts.

The command verifies how many rows Spark reads. Repeated versions of the same
order line are preserved here so the diagnosis can account for each one.
"""

from pathlib import Path

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession, functions as F

from parquet_source import inspect_export, inventory_parquet, read_parquet


# The order ID plus the line number identify a line across multiple exports.
# Use decimal money to preserve exact cedi amounts for Finance reconciliation.
COMMON_FIELDS: list[tuple[str, pa.DataType]] = [
    ("order_id", pa.string()),
    ("line_no", pa.int32()),
    ("product_id", pa.int32()),
    ("quantity", pa.int32()),
    ("unit_price_ghs", pa.decimal128(12, 2)),
    ("discount_ghs", pa.decimal128(12, 2)),
    ("promo_code", pa.string()),
    ("order_ts", pa.timestamp("us")),  # When the customer placed the order.
    ("channel", pa.string()),
    ("city", pa.string()),
    ("status", pa.string()),
    ("exported_at", pa.timestamp("us")),  # When this version was exported.
]

# Keep source IDs as delivered. The platform format can contain letters and leading zeros.
SOURCE_SCHEMAS: dict[str, pa.Schema] = {
    "legacy": pa.schema(COMMON_FIELDS + [("customer_id", pa.int64())]),
    "platform": pa.schema(COMMON_FIELDS + [("customer_id", pa.string())]),
}

# The printed schema shows the ID type. Keep sample values free of customer IDs.
SAMPLE_COLUMNS = ("quantity", "unit_price_ghs", "discount_ghs", "status")


def read_order_lines(spark: SparkSession, root: Path) -> tuple[DataFrame, int]:
    """Read the validated layouts together and return the raw footer total."""
    files, counts = inventory_parquet(root, "orders", SOURCE_SCHEMAS)
    # The checked legacy field is signed int64. Spark renders every value as
    # exact decimal text and preserves nulls. The platform field is already
    # string, so this common projection also preserves prefixes and zeroes.
    layouts = iter(
        read_parquet(spark, SOURCE_SCHEMAS[era], paths)
        .withColumn("customer_id", F.col("customer_id").cast("string"))
        for era, paths in files.items() if paths
    )
    orders = next(layouts)
    for frame in layouts:
        orders = orders.unionByName(frame)
    return orders, sum(counts.values())


if __name__ == "__main__":
    inspect_export("orders", SOURCE_SCHEMAS, dict.fromkeys(SOURCE_SCHEMAS, SAMPLE_COLUMNS))
