"""Inspect raw clickstream Parquet files with the schema for each storefront era.

The command verifies the file layouts and counts rows. It leaves event labels,
prices, timestamps, and duplicate deliveries as they appeared in the export.
"""

import pyarrow as pa

from parquet_source import inspect_export


# These fields have the same representation in both storefronts. An order ID
# is only expected where the shopper action is associated with an order.
COMMON_FIELDS: list[tuple[str, pa.DataType]] = [
    ("event_id", pa.string()),
    ("session_id", pa.string()),
    ("customer_id", pa.int64()),
    ("product_id", pa.int32()),
    ("event_type", pa.string()),
    ("device", pa.string()),
    ("city", pa.string()),
    ("referrer", pa.string()),
    ("order_id", pa.string()),
]

# Keep the legacy wall-clock timestamp and the new UTC instant distinct.
# The price columns also use different units, so each era gets its own read.
SOURCE_SCHEMAS: dict[str, pa.Schema] = {
    "legacy": pa.schema(COMMON_FIELDS + [
        ("event_ts", pa.timestamp("us")),
        ("price_ghs", pa.float64()),
    ]),
    "platform": pa.schema(COMMON_FIELDS + [
        ("event_ts", pa.timestamp("us", tz="UTC")),
        ("price_pesewas", pa.int64()),
        ("app_version", pa.string()),
    ]),
}


# Show the timestamp and price representations without printing event,
# session, customer, product, or order identifiers.
SAMPLE_COLUMNS = {
    "legacy": ("event_type", "event_ts", "price_ghs"),
    "platform": ("event_type", "event_ts", "price_pesewas"),
}


if __name__ == "__main__":
    inspect_export("clickstream", SOURCE_SCHEMAS, SAMPLE_COLUMNS)
