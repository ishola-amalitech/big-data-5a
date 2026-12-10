"""Validate and inspect both clickstream export layouts."""

import pyarrow as pa

from parquet_source import inspect_export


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


if __name__ == "__main__":
    inspect_export("clickstream", SOURCE_SCHEMAS, {
        "legacy": ("event_type", "event_ts", "price_ghs"),
        "platform": ("event_type", "event_ts", "price_pesewas"),
    })
