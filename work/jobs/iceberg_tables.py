"""Publish and read pinned snapshots in the lab's single-writer Iceberg catalog."""

from argparse import ArgumentTypeError
import re

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.functions.partitioning import months


BENCHMARK_NAMESPACE = re.compile(r"benchmark_curated(?:_[a-z0-9_]+)?")


def benchmark_namespace(value: str) -> str:
    """Restrict scratch benchmark operations to the curated benchmark namespace."""
    if BENCHMARK_NAMESPACE.fullmatch(value):
        return value
    raise ArgumentTypeError("use benchmark_curated or benchmark_curated_<name>")


def history_namespace(value: str) -> str:
    """Allow the live history locations and explicitly named benchmark copies."""
    if (
        value in ("development", "curated")
        or BENCHMARK_NAMESPACE.fullmatch(value)
        or re.fullmatch(r"recovery_[a-z0-9_]+", value)
    ):
        return value
    raise ArgumentTypeError("use development, curated, benchmark_curated_<name>, or recovery_<name>")


def live_files(spark: SparkSession, table: str) -> dict[str, tuple[int, int, int]]:
    """Capture current file identities, content types, row counts, and sizes."""
    files = spark.table(f"{table}.files").select(
        "file_path", "content", "record_count", "file_size_in_bytes"
    )
    return {
        row.file_path: (row.content, row.record_count, row.file_size_in_bytes)
        for row in files.collect()
    }


def read_current_snapshot(spark: SparkSession, table: str) -> tuple[int, DataFrame]:
    """Return the main snapshot ID and a DataFrame pinned to that version."""
    if not spark.catalog.tableExists(table):
        raise ValueError(f"{table} does not exist")
    snapshot = spark.table(f"{table}.refs").where(F.col("name") == "main").first()
    if snapshot is None:
        raise ValueError(f"{table} has no committed snapshot")
    snapshot_id: int = snapshot.snapshot_id
    # Pin downstream reads and verification to this version, even if a later
    # rebuild changes the current table. Spark 4 supplies the SQL syntax.
    query = f"SELECT * FROM {table} VERSION AS OF {snapshot_id}"
    return snapshot_id, spark.sql(query)  # pyright: ignore[reportUnknownMemberType]


def write_monthly_table(
    spark: SparkSession, rows: DataFrame, namespace: str, name: str, timestamp: str
) -> tuple[int, DataFrame]:
    """Commit a batch and return the snapshot to verify against reconciled inputs."""
    # The job supplies a fixed table name and an argparse-validated namespace.
    create_namespace = f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}"
    # PySpark leaves the unused positional SQL-parameter list untyped.
    spark.sql(create_namespace)  # pyright: ignore[reportUnknownMemberType]
    table = f"lake.{namespace}.{name}"
    writer = rows.writeTo(table)
    if spark.catalog.tableExists(table):
        # A full refresh must contain data. Check for one row before replacing
        # the existing snapshot, without running a separate full row count.
        if rows.isEmpty():
            raise ValueError(f"Refusing to replace {table} with an empty full refresh")
        # A full refresh replaces rows while preserving the table's metadata,
        # partition evolution, and prior snapshots for audit.
        writer.overwrite(F.lit(True))
    else:
        writer.using("iceberg").partitionedBy(months(timestamp)).create()
    snapshot_id, published = read_current_snapshot(spark, table)
    print(f"Committed {table} snapshot {snapshot_id}")
    return snapshot_id, published
