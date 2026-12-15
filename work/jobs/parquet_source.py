"""Shared schema validation, Spark loading, and row-count checks for raw Parquet."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


# Arrow describes the schema in the footer. Spark needs its own type objects.
# In particular, a wall-clock timestamp and a UTC instant have different types.
SPARK_TYPES: dict[pa.DataType, T.DataType] = {
    pa.string(): T.StringType(),
    pa.int64(): T.LongType(),
    pa.int32(): T.IntegerType(),
    pa.timestamp("us"): T.TimestampNTZType(),
    pa.timestamp("us", tz="UTC"): T.TimestampType(),
    pa.date32(): T.DateType(),
    pa.float64(): T.DoubleType(),
    pa.decimal128(12, 2): T.DecimalType(12, 2),
}


def schema_fields(schema: pa.Schema) -> Iterable[pa.Field[pa.DataType]]:
    # Arrow's stubs leave the iterator's field type parameter unspecified.
    return cast("Iterable[pa.Field[pa.DataType]]", schema)


def overlaps_time_range(
    metadata: pq.FileMetaData, column_index: int, start: datetime, end: datetime
) -> bool:
    """Skip a file only if every row group's clock statistics rule it out."""
    for group_index in range(metadata.num_row_groups):
        statistics = metadata.row_group(group_index).column(column_index).statistics
        if statistics is None or not statistics.has_min_max or statistics.null_count != 0:
            return True
        earliest: object = statistics.min
        latest: object = statistics.max
        if not isinstance(earliest, datetime) or not isinstance(latest, datetime):
            return True
        # Legacy wall clocks are Ghana time. Platform times already carry UTC.
        if earliest.replace(tzinfo=UTC) < end and latest.replace(tzinfo=UTC) >= start:
            return True
    return False


def inventory_parquet(
    root: Path,
    source: str,
    schemas: dict[str, pa.Schema],
    *,
    time_range: tuple[str, datetime, datetime] | None = None,
) -> tuple[dict[str, list[Path]], dict[str, int]]:
    """Return file paths and footer row totals by recognized schema.

    Open only the metadata in this pass. A layout outside the declared variants
    stops the job with the file path and observed schema before any Spark scan.
    """
    files: dict[str, list[Path]] = {era: [] for era in schemas}
    row_counts = dict.fromkeys(schemas, 0)
    paths = [root] if root.is_file() else sorted(root.rglob("*.parquet"))
    if not paths:
        raise ValueError(f"No {source} Parquet files found under {root}")

    # Compare footer schemas by name, independent of column order and folder layout.
    expected = {
        era: sorted(schema_fields(schema), key=lambda field: field.name)
        for era, schema in schemas.items()
    }
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            observed = sorted(schema_fields(parquet.schema_arrow), key=lambda field: field.name)
            for era, fields in expected.items():
                if observed == fields:
                    if time_range is None or overlaps_time_range(
                        parquet.metadata,
                        parquet.schema_arrow.get_field_index(time_range[0]),
                        time_range[1],
                        time_range[2],
                    ):
                        files[era].append(path)
                        row_counts[era] += parquet.metadata.num_rows
                    break
            else:
                raise ValueError(
                    f"Unsupported {source} schema in {path}. "
                    f"Expected one of {', '.join(schemas)}.\n{parquet.schema_arrow}"
                )
    return files, row_counts


def read_parquet(spark: SparkSession, source_schema: pa.Schema, files: list[Path]) -> DataFrame:
    """Read files whose footers have already matched the declared Arrow schema."""
    schema = T.StructType([
        T.StructField(field.name, SPARK_TYPES[field.type], field.nullable)
        for field in schema_fields(source_schema)
    ])
    # Read file columns. Folder dates describe arrival or export, which can lag event time.
    return (
        spark.read.schema(schema)
        .option("recursiveFileLookup", "true")
        .parquet(*map(str, files))
    )


def verify_rows(rows: DataFrame, expected_rows: int, label: str) -> None:
    """Force a typed Spark scan and compare its row count with the file metadata."""
    # Count non-null values to make Spark read every declared column.
    profile = rows.agg(
        F.count("*").alias("raw_rows"),
        *[F.count(name).alias(name) for name in rows.columns],
    ).first()
    if profile is None:
        raise ValueError(f"{label}: Spark did not return a row count")
    actual_rows: object = profile["raw_rows"]
    if not isinstance(actual_rows, int):
        raise ValueError(f"{label}: Spark returned an invalid row count: {actual_rows!r}")
    if actual_rows != expected_rows:
        raise ValueError(f"{label}: Spark read {actual_rows:,} rows, expected {expected_rows:,}")
    print(f"{label}: Spark verified {actual_rows:,} raw rows")


def inspect_export(
    source: str, schemas: dict[str, pa.Schema], sample_columns: dict[str, tuple[str, ...]]
) -> None:
    """Run the same command-line verification workflow for any Parquet source."""
    parser = argparse.ArgumentParser(
        description=f"Validate and inspect raw {source} Parquet files."
    )
    parser.add_argument("source_dir", type=Path)
    parser.add_argument("--sample", action="store_true", help="Read one file per era in Spark.")
    args = parser.parse_args()
    root: Path = args.source_dir
    sample: bool = args.sample
    # Validate every file even when sample mode reads only one file per layout.
    # A malformed file elsewhere in the export should still be visible.
    files, row_counts = inventory_parquet(root, source, schemas)
    for era, paths in files.items():
        print(f"{era}: {len(paths):,} files, {row_counts[era]:,} raw rows from footers")

    spark = SparkSession.builder.appName(f"lab5a-read-{source}").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        for era, paths in files.items():
            if not paths:
                continue
            selected = paths[:1] if sample else paths
            rows = read_parquet(spark, schemas[era], selected)
            print(f"{era}: reading {len(selected):,} files, starting with {selected[0]}")
            rows.printSchema()
            if sample:
                rows.select(*sample_columns[era]).show(3, truncate=False)
            expected_rows = row_counts[era]
            if sample:
                # Compare with the footer of the one file actually selected.
                with pq.ParquetFile(selected[0]) as parquet:
                    expected_rows = parquet.metadata.num_rows
            verify_rows(rows, expected_rows, era)
    finally:
        spark.stop()
