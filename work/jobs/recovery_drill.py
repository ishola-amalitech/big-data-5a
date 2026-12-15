"""Prepare isolated Iceberg drills and verify results without exposing row keys."""

import argparse
from collections.abc import Iterable, Iterator
import json
import os
from pathlib import Path
from time import sleep, time
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.functions.partitioning import months

from history_maintenance import evidence, sql
from iceberg_tables import history_namespace, read_current_snapshot
from rebuild_month import equal_rows

DATA = Path("/home/jovyan/data/cohort_1-dev-002")
FIXTURES = Path("/home/jovyan/lake/recovery-fixtures")
HISTORY = ("shopper_events", "order_lines", "promotion_performance")
SCHEMA = T.StructType([
    T.StructField("line_id", T.LongType(), nullable=False),
    T.StructField("revenue_ghs", T.LongType(), nullable=False),
])


def slow_partition(index: int, values: Iterable[int]) -> Iterator[tuple[int, int]]:
    """Let one synthetic write task finish while holding three siblings open."""
    # This uses synthetic test rows only. The lab's history jobs keep their
    # normal Spark SQL hot path and contain no injected failures or delays.
    if index:
        sleep(240)
    for value in values:
        yield value, 999


def draft_schema_fixture(namespace: str) -> None:
    """Create one changed Parquet delivery beside links to the original inputs."""
    target = FIXTURES / namespace / "changed"
    target.mkdir(parents=True)
    for name in ("orders", "reference"):
        (target / name).symlink_to(DATA / name, target_is_directory=True)
    paths = sorted((DATA / "clickstream").rglob("*.parquet"))
    if not paths:
        raise RuntimeError("Development clickstream evidence is missing")
    changed = paths[0]
    for path in paths:
        output = target / path.relative_to(DATA)
        output.parent.mkdir(parents=True, exist_ok=True)
        if path == changed:
            # The fixture intentionally changes just this field in one known
            # delivery. Read the single physical file, without Hive columns.
            with pq.ParquetFile(path) as parquet:
                rows = parquet.read()  # pyright: ignore[reportUnknownMemberType]
            at = rows.schema.get_field_index("product_id")
            rows = rows.set_column(at, "product_id", rows.column(at).cast(pa.string()))
            pq.write_table(rows, output)  # pyright: ignore[reportUnknownMemberType]
        else:
            output.symlink_to(path)
    evidence("changed_fixture", changed_files=1, delivery_files=len(paths),
             column="product_id", new_type="string")


def setup(spark: SparkSession, namespace: str, fixture: str) -> None:
    """Copy development history and create independently verifiable audit versions."""
    stock = FIXTURES / namespace
    stock.mkdir(parents=True)
    sql(spark, f"CREATE NAMESPACE lake.{namespace}").collect()
    configs = dict(zip(HISTORY, ("event_ts", "order_ts", None), strict=True))
    starting: dict[str, int] = {}
    for name, clock in configs.items():
        _, source = read_current_snapshot(spark, f"lake.development.{name}")
        writer = source.writeTo(f"lake.{namespace}.{name}").using("iceberg")
        if clock:
            writer = writer.partitionedBy(months(clock))
        writer.create()
        starting[name] = read_current_snapshot(spark, f"lake.{namespace}.{name}")[0]

    # Use small, ordinary Parquet files so both a partially written file
    # and the storage effect of compaction are simple to verify.
    rows = spark.range(80).select(
        F.col("id").alias("line_id"), F.when(F.col("id") == 0, 100).otherwise(0).cast("long")
        .alias("revenue_ghs")
    ).repartition(8)
    rows.writeTo(fixture).using("iceberg").create()
    before, _ = read_current_snapshot(spark, fixture)
    corrected = rows.withColumn(
        "revenue_ghs", F.when(F.col("line_id") == 0, 80).otherwise(0).cast("long"),
    )
    corrected.writeTo(fixture).overwrite(F.lit(True))
    after, _ = read_current_snapshot(spark, fixture)
    for label, key in (("finance_before", before), ("finance_after", after)):
        sql(spark, f"ALTER TABLE {fixture} CREATE TAG {label} AS OF VERSION {key}").collect()
    # A third version gives expiry an eligible snapshot while both audits
    # remain tagged. Its files also form the killed writer's known base.
    corrected.writeTo(fixture).overwrite(F.lit(True))
    current, _ = read_current_snapshot(spark, fixture)
    start = {"before": before, "after": after, "current": current, "history": starting}
    (stock / "start.json").write_text(json.dumps(start), encoding="utf-8")
    evidence("setup", **start)
    draft_schema_fixture(namespace)


def write_interruptibly(spark: SparkSession, table: str) -> None:
    """Begin a single overwrite and leave time to stop it after one file appears."""
    rows = spark.sparkContext.parallelize(list(range(80)), 4).mapPartitionsWithIndex(slow_partition)
    spark.createDataFrame(rows, schema=SCHEMA).writeTo(table).overwrite(F.lit(True))
    raise RuntimeError("The interruption window elapsed before the test stopped this writer")


def month_check(spark: SparkSession, namespace: str, changed: bool) -> None:
    """Check exact rows, both history-file guards, and promotion provenance."""
    stock = FIXTURES / namespace
    data = json.loads((stock / "start.json").read_text(encoding="utf-8"))
    current: dict[str, int] = {}
    for name in HISTORY:
        table = f"lake.{namespace}.{name}"
        key, rows = read_current_snapshot(spark, table)
        previous = cast(int, data["history"][name])
        if changed:
            if key != previous:
                raise RuntimeError(f"{table} changed after schema rejection")
            continue
        if key == previous:
            raise RuntimeError(f"{table} did not receive a new snapshot")
        reference = sql(spark, f"SELECT * FROM {table} VERSION AS OF {previous}")
        if name == "promotion_performance":
            fields = [field for field in rows.columns if not field.endswith("_snapshot_id")]
            rows, reference = rows.select(*fields), reference.select(*fields)
        if not equal_rows(rows, reference):
            raise RuntimeError(f"{table} differs from the known-good history")
        current[name] = key
    if not changed:
        report = spark.table(f"lake.{namespace}.promotion_performance")
        events_match = F.col("shopper_events_snapshot_id").eqNullSafe(F.lit(current["shopper_events"]))
        orders_match = F.col("order_lines_snapshot_id").eqNullSafe(F.lit(current["order_lines"]))
        refreshed = report.where(events_match | orders_match)
        refreshed_count = refreshed.count()
        if not refreshed_count or refreshed.where(~(events_match & orders_match)).limit(1).count():
            raise RuntimeError("A refreshed promotion is missing one of its repaired inputs")
        evidence("recovered_month", snapshots=current, refreshed_promotions=refreshed_count)
    else:
        evidence("schema_rejected", unchanged_tables=len(HISTORY))


def audit(spark: SparkSession, namespace: str, table: str, stage: str) -> None:
    """Check exact fixture rows and prove original and corrected reads still work."""
    data = json.loads((FIXTURES / namespace / "start.json").read_text(encoding="utf-8"))
    key, current = read_current_snapshot(spark, table)
    after = cast(int, data["after"])
    before = cast(int, data["before"])
    if stage == "interrupted" and key != cast(int, data["current"]):
        raise RuntimeError("The stopped writer advanced the main reference")
    corrected = sql(spark, f"SELECT * FROM {table} VERSION AS OF {after}")
    if not equal_rows(current, corrected):
        raise RuntimeError("Readers see a result that differs from the corrected version")
    original_total = sql(
        spark, f"SELECT SUM(revenue_ghs) AS total FROM {table} VERSION AS OF {before}"
    ).first()
    corrected_total = corrected.agg(F.sum("revenue_ghs").alias("total")).first()
    if (
        original_total is None or corrected_total is None
        or (original_total.total, corrected_total.total) != (100, 80)
    ):
        raise RuntimeError("One or both protected audit amounts changed")
    evidence(stage, current=key, before=before, after=after, rows=current.count(),
             original_revenue=100, corrected_revenue=80)


def age_candidates(namespace: str) -> None:
    """Backdate only newly written files from the stopped scratch writer."""
    stock = FIXTURES / namespace
    data = Path("/home/jovyan/lake/warehouse") / namespace / "orders_fixture/data"
    baseline = set(json.loads((stock / "files_before.json").read_text(encoding="utf-8")))
    candidates = {path.name for path in data.glob("*.parquet")} - baseline
    if not candidates:
        raise RuntimeError("The interrupted writer left no new data files")
    # The launcher calls this after verifying the writer stopped and the
    # table's main snapshot did not advance. This simulates three days passing.
    past = time() - 4 * 86_400
    for name in candidates:
        path = data / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("Unexpected path in scratch orphan evidence")
        os.utime(path, (past, past))
    evidence("aged_interrupted_files", files=len(candidates))


def main() -> None:
    """Execute one reproducible rehearsal action against a guarded namespace."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("setup", "interruptible-write", "interrupted",
                                          "audit-final", "schema-check", "month-check", "age-orphans"))
    parser.add_argument("--namespace", required=True, type=history_namespace)
    args = parser.parse_args()
    namespace: str = args.namespace
    if not namespace.startswith("recovery_"):
        parser.error("the rehearsal requires a recovery_* namespace")
    action: str = args.action
    if action == "age-orphans":
        age_candidates(namespace)
        return
    fixture = f"lake.{namespace}.orders_fixture"
    spark = SparkSession.builder.appName(f"lab5a-recovery-{action}").config(
        "spark.sql.session.timeZone", "UTC"
    ).getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        evidence("application", operation=action, id=spark.sparkContext.applicationId)
        if action == "setup":
            setup(spark, namespace, fixture)
        elif action == "interruptible-write":
            write_interruptibly(spark, fixture)
        elif action in ("schema-check", "month-check"):
            month_check(spark, namespace, changed=action == "schema-check")
        else:
            audit(spark, namespace, fixture, stage=action)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
