"""Validate and read the small files used to look up products, promotions, and corrections."""

import argparse
import csv
from pathlib import Path

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from parquet_source import inventory_parquet, read_parquet, verify_rows


PRODUCTS_SCHEMA = pa.schema([
    ("product_id", pa.int32()),
    ("product_name", pa.string()),
    ("category", pa.string()),
    ("subcategory", pa.string()),
    ("brand", pa.string()),
    ("list_price_ghs", pa.decimal128(12, 2)),
    ("launched_on", pa.date32()),
])

# The calendar specifies local clock times. Keep those times until we align event timestamps.
PROMOTIONS_SCHEMA = T.StructType([
    T.StructField("promo_code", T.StringType()),
    T.StructField("promo_name", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("hero_product_id", T.IntegerType()),
    T.StructField("discount_pct", T.IntegerType()),
    T.StructField("starts_at_local", T.TimestampNTZType()),
    T.StructField("ends_at_local", T.TimestampNTZType()),
])

# Finance gives a replacement discount for a specific order line. Keep the
# reason and date alongside the amount so applying it later can be audited.
CORRECTIONS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("line_no", T.IntegerType()),
    T.StructField("correct_discount_ghs", T.DecimalType(12, 2)),
    T.StructField("reason", T.StringType()),
    T.StructField("raised_on", T.DateType()),
])


def read_products(spark: SparkSession, path: Path) -> tuple[DataFrame, int]:
    """Check the catalogue footer and return the typed frame and source row count."""
    files, counts = inventory_parquet(path, "products", {"current": PRODUCTS_SCHEMA})
    products = read_parquet(spark, PRODUCTS_SCHEMA, files["current"])
    # Reject a missing or repeated lookup key before a join can drop or multiply rows.
    if products.select("product_id").dropna().distinct().count() != counts["current"]:
        raise ValueError(f"{path}: expected one row per non-null product ID")
    return products, counts["current"]


def read_csv(spark: SparkSession, path: Path, schema: T.StructType) -> tuple[DataFrame, int]:
    """Check CSV record shape before handing typed parsing to Spark."""
    expected_header = schema.fieldNames()
    # Check field count explicitly. Spark CSV can discard extra fields even in FAILFAST mode.
    count = 0
    with path.open(encoding="utf-8", newline="") as stream:
        records = csv.reader(stream, strict=True)
        try:
            header = next(records, None)
            if header is not None and len(set(header)) != len(header):
                raise ValueError(f"{path}: duplicate names in the CSV header")
            if header != expected_header:
                raise ValueError(f"{path}: expected header {expected_header}, found {header}")
            for record in records:
                if len(record) != len(expected_header):
                    raise ValueError(
                        f"{path}:{records.line_num}: expected {len(expected_header)} fields, "
                        f"found {len(record)}"
                    )
                count += 1
        except csv.Error as error:
            raise ValueError(f"{path}:{records.line_num}: {error}") from error

    # Parse quoted records consistently and declare local-time and date
    # formats explicitly. verify_rows forces the parsing errors to surface.
    rows = (
        spark.read.schema(schema)
        .options(
            header="true",
            mode="FAILFAST",
            multiLine="true",
            escape='"',
            dateFormat="yyyy-MM-dd",
            timestampNTZFormat="yyyy-MM-dd HH:mm",
        )
        .csv(str(path))
    )
    return rows, count


def read_promotions(spark: SparkSession, path: Path) -> tuple[DataFrame, int]:
    """Reject invalid window keys and boundaries before comparing promotion totals."""
    promos, expected_rows = read_csv(spark, path, PROMOTIONS_SCHEMA)
    valid_code = F.when(F.trim("promo_code") != "", F.col("promo_code"))
    invalid_window = (
        F.col("starts_at_local").isNull()
        | F.col("ends_at_local").isNull()
        | (F.col("starts_at_local") >= F.col("ends_at_local"))
        | F.col("category").isNull()
        | (F.trim("category") == "")
    )
    checks = promos.agg(
        F.count_distinct(valid_code).alias("distinct_codes"),
        F.count_if(invalid_window).alias("invalid_windows"),
    ).first()
    if checks is None or checks.distinct_codes != expected_rows:
        raise ValueError(f"{path}: expected one non-blank promotion code per row")
    if checks.invalid_windows:
        raise ValueError(f"{path}: {checks.invalid_windows} invalid calendar windows")
    return promos, expected_rows


def read_corrections(spark: SparkSession, path: Path) -> tuple[DataFrame, int]:
    return read_csv(spark, path, CORRECTIONS_SCHEMA)


def main() -> None:
    """Verify that Spark parses every declared column in each reference file."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    args = parser.parse_args()
    root: Path = args.export_dir

    spark = SparkSession.builder.appName("lab5a-read-reference").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        for label, reader, path in (
            ("products", read_products, root / "reference/products.parquet"),
            ("promotions", read_promotions, root / "reference/promotions.csv"),
            (
                "Finance corrections",
                read_corrections,
                root / "corrections/finance_corrections.csv",
            ),
        ):
            rows, expected_rows = reader(spark, path)
            verify_rows(rows, expected_rows, label)
            rows.printSchema()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
