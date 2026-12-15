"""Inspect history or perform verified Iceberg maintenance in a recovery namespace."""

import argparse
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from time import perf_counter
from typing import cast

from pyspark.sql import DataFrame, SparkSession, functions as F

from iceberg_tables import history_namespace, live_files, read_current_snapshot
from rebuild_month import equal_rows

TABLES = ("shopper_events", "order_lines", "promotion_performance", "finance_correction_audit",
          "orders_fixture")


def sql(spark: SparkSession, statement: str) -> DataFrame:
    """Run a statement built from validated table names and typed parameters."""
    return spark.sql(statement)  # pyright: ignore[reportUnknownMemberType]


def evidence(action: str, **metrics: object) -> None:
    """Emit aggregate operator evidence without listing file paths or row keys."""
    print("RECOVERY " + json.dumps({"action": action, **metrics}, default=str), flush=True)


def snapshots(spark: SparkSession, table: str) -> set[int]:
    """Return all retained snapshots, including staged or rolled-back versions."""
    return {cast(int, row.snapshot_id) for row in spark.table(f"{table}.snapshots").collect()}


def inspect(spark: SparkSession, namespace: str, names: tuple[str, ...]) -> None:
    """Report the visible main snapshot, named references and recent transitions."""
    for name in names:
        table = f"lake.{namespace}.{name}"
        current, _ = read_current_snapshot(spark, table)
        history = spark.table(f"{table}.history").orderBy(F.desc("made_current_at")).limit(5)
        refs = spark.table(f"{table}.refs").select("name", "snapshot_id").collect()
        evidence(
            "inspect",
            table=table,
            current=current,
            snapshots=len(snapshots(spark, table)),
            refs=[row.asDict() for row in refs],
            history=[row.asDict() for row in history.collect()],
        )


def compact(spark: SparkSession, table: str) -> None:
    """Bin-pack small files in one commit and compare exact rows with the input."""
    before, previous = read_current_snapshot(spark, table)
    old = live_files(spark, table)
    result = sql(spark, f"CALL lake.system.rewrite_data_files(table => '{table}')").first()
    after, current = read_current_snapshot(spark, table)
    new = live_files(spark, table)
    if not equal_rows(previous, current):
        raise RuntimeError("Compaction changed visible rows")
    evidence("compact", table=table, before=before, after=after,
             files_before=len(old), files_after=len(new), rows=current.count(),
             bytes_before=sum(item[2] for item in old.values()),
             bytes_after=sum(item[2] for item in new.values()),
             procedure=result.asDict() if result else {})


def expire(spark: SparkSession, table: str, chosen: list[int]) -> None:
    """Expire explicit unpinned IDs, with all named snapshots read before and after."""
    refs = {cast(int, row.snapshot_id) for row in spark.table(f"{table}.refs").collect()}
    before = snapshots(spark, table)
    if set(chosen) & refs or not set(chosen) <= before:
        raise ValueError("Expiry requires retained IDs outside main and all named references")
    counts = {key: sql(spark, f"SELECT count(*) FROM {table} VERSION AS OF {key}").first()
              for key in refs}
    ids = ", ".join(str(key) for key in chosen)
    # An explicit early cutoff confines expiry to the supplied IDs even if
    # this table has older, untagged snapshots unrelated to the rehearsal.
    result = sql(spark, f"""CALL lake.system.expire_snapshots(
      table => '{table}', older_than => TIMESTAMP '1970-01-01 00:00:00',
      snapshot_ids => ARRAY({ids}))""").first()
    after = snapshots(spark, table)
    if before - after != set(chosen) or any(
        sql(spark, f"SELECT count(*) FROM {table} VERSION AS OF {key}").first() != count
        for key, count in counts.items()
    ):
        raise RuntimeError("Expiry changed an unexpected snapshot or a pinned read")
    evidence("expire", table=table, snapshots_before=len(before), snapshots_after=len(after),
             expired=sorted(before - after), protected=sorted(refs),
             procedure=result.asDict() if result else {})


def clean_orphans(spark: SparkSession, table: str, identifier: str, expected: str | None) -> None:
    """Preview aged table data files and apply only the reviewed candidate digest."""
    namespace, name = identifier.split(".")
    location = f"file:/home/jovyan/lake/warehouse/{namespace}/{name}/data"
    cutoff = (datetime.now(UTC) - timedelta(days=3, minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
    options = (f"table => '{table}', location => '{location}', "
               f"older_than => TIMESTAMP '{cutoff}'")
    preview = sql(spark, f"CALL lake.system.remove_orphan_files({options}, dry_run => true)")
    paths = sorted(cast(str, row.orphan_file_location) for row in preview.collect())
    digest = sha256(json.dumps(paths).encode()).hexdigest()
    if expected is not None:
        if digest != expected:
            raise ValueError("Orphan candidates changed. Review a fresh dry run.")
        removed = sql(spark, f"CALL lake.system.remove_orphan_files({options}, dry_run => false)")
        if sorted(cast(str, row.orphan_file_location) for row in removed.collect()) != paths:
            raise RuntimeError("Orphan removal differed from the approved preview")
        if sql(spark, f"CALL lake.system.remove_orphan_files({options}, dry_run => true)").count():
            raise RuntimeError("Orphans remain after cleanup")
    evidence("orphans_removed" if expected is not None else "orphans_preview",
             table=table, count=len(paths), digest=digest)


def main() -> None:
    """Check table scope, restrict destructive rehearsals, and log each outcome."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inspect", "compact", "expire", "orphans", "rollback"))
    parser.add_argument("--namespace", type=history_namespace, required=True)
    parser.add_argument("--table", choices=TABLES)
    parser.add_argument("--snapshot-id", type=int, action="append")
    parser.add_argument("--apply-digest", help="Digest from the orphan preview")
    args = parser.parse_args()
    namespace: str = args.namespace
    name: str | None = args.table
    ids: list[int] = args.snapshot_id or []
    if args.action == "compact":
        if name is None or (not namespace.startswith("recovery_") and (
            namespace not in ("development", "curated") or name == "orders_fixture"
        )):
            parser.error("compaction requires a history table or a recovery_* fixture")
    elif args.action != "inspect" and (not namespace.startswith("recovery_") or name is None):
        parser.error("expiry, orphan cleanup, and rollback require a recovery_* namespace and --table")
    if (args.action == "expire" and not ids) or (args.action == "rollback" and len(ids) != 1):
        parser.error("expire requires --snapshot-id, and rollback requires exactly one")
    spark = SparkSession.builder.appName("lab5a-history-maintenance").config(
        "spark.sql.session.timeZone", "UTC"
    ).getOrCreate()
    started = perf_counter()
    try:
        spark.sparkContext.setLogLevel("WARN")
        if args.action == "inspect":
            inspect(spark, namespace, (name,) if name else TABLES[:3])
        else:
            identifier = f"{namespace}.{name}"
            table = f"lake.{identifier}"
            if args.action == "compact":
                compact(spark, table)
            elif args.action == "expire":
                expire(spark, table, ids)
            elif args.action == "orphans":
                clean_orphans(spark, table, identifier, args.apply_digest)
            elif args.action == "rollback":
                sql(spark, f"CALL lake.system.rollback_to_snapshot('{table}', {ids[0]})").collect()
                current, _ = read_current_snapshot(spark, table)
                if current != ids[0]:
                    raise RuntimeError("Rollback did not restore the requested snapshot")
                evidence("rollback", table=table, current=current)
        evidence("complete", operation=args.action, seconds=round(perf_counter() - started, 3),
                 application=spark.sparkContext.applicationId)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
