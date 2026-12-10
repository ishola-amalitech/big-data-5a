"""Validate and inspect both orders export layouts."""

import pyarrow as pa

from parquet_source import inspect_export


COMMON_FIELDS: list[tuple[str, pa.DataType]] = [
    ("order_id", pa.string()),
    ("line_no", pa.int32()),
    ("product_id", pa.int32()),
    ("quantity", pa.int32()),
    ("unit_price_ghs", pa.decimal128(12, 2)),
    ("discount_ghs", pa.decimal128(12, 2)),
    ("promo_code", pa.string()),
    ("order_ts", pa.timestamp("us")),
    ("channel", pa.string()),
    ("city", pa.string()),
    ("status", pa.string()),
    ("exported_at", pa.timestamp("us")),
]

# Keep source IDs as delivered. The platform format can contain letters and leading zeros.
SOURCE_SCHEMAS: dict[str, pa.Schema] = {
    "legacy": pa.schema(COMMON_FIELDS + [("customer_id", pa.int64())]),
    "platform": pa.schema(COMMON_FIELDS + [("customer_id", pa.string())]),
}

SAMPLE_COLUMNS = ("customer_id", "quantity", "unit_price_ghs", "discount_ghs", "status")


if __name__ == "__main__":
    inspect_export("orders", SOURCE_SCHEMAS, dict.fromkeys(SOURCE_SCHEMAS, SAMPLE_COLUMNS))
