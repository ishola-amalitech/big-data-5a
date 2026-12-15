"""Export aggregate planner inputs from a pinned Iceberg order-lines snapshot.

Inputs are the validated promotion calendar, product catalogue, Finance audit,
and curated order lines. Output is one atomically replaced JSON file. Slot
totals and campaign product totals reconcile directly to the pinned snapshot.
The file carries no customer or order identifiers.
"""

import argparse
import json
import re
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import DataFrame, SparkSession, functions as F

from build_promotion_report import HISTORY_END, HISTORY_START
from iceberg_tables import read_current_snapshot
from read_reference import read_products, read_promotions


START_HOURS = (10, 12, 18, 19, 20, 21)


def slot_metrics(orders: DataFrame) -> DataFrame:
    """Count an order once per category and slot, and preserve monetary totals."""
    # Each line can land in the slot starting this hour and the one starting an
    # hour earlier. The supported slots are exactly two hours and end before midnight.
    return (
        orders.withColumn("hour", F.hour("order_ts"))
        .withColumn("start_hour", F.explode(F.array(F.col("hour"), F.col("hour") - 1)))
        .where(F.col("start_hour").isin(*START_HOURS))
        .groupBy(F.to_date("order_ts").alias("day"), "start_hour", "category")
        .agg(
            F.count_distinct(F.when(F.col("eligible"), F.col("order_id"))).alias("orders"),
            F.sum(F.when(F.col("eligible"), F.col("revenue")).otherwise(0)).alias("revenue_ghs"),
            F.sum("sale_quantity").alias("units"),
            F.max("known_on").alias("known_on"),
        )
    )


def campaign_products(orders: DataFrame, calendar: DataFrame) -> DataFrame:
    """Measure SKU demand and the basket value eligible for the campaign discount."""
    two_hour = calendar.where(
        (F.col("ends_at_local") == F.col("starts_at_local") + F.expr("INTERVAL 2 HOURS"))
        & (F.col("starts_at_local") == F.date_trunc("hour", "starts_at_local"))
        & F.hour("starts_at_local").isin(*START_HOURS)
    ).select(
        F.col("promo_code").alias("campaign_code"),
        F.col("category").alias("campaign_category"),
        "starts_at_local",
        "ends_at_local",
        F.to_date("starts_at_local").alias("day"),
    )
    # Compare day first to avoid crossing all order lines with all promotions.
    # Only lines carrying the campaign code are repriced in discount scenarios.
    return (
        orders.where(F.col("eligible")).withColumn("day", F.to_date("order_ts"))
        .join(F.broadcast(two_hour), "day")
        .where(
            (F.col("category") == F.col("campaign_category"))
            & (F.col("order_ts") >= F.col("starts_at_local"))
            & (F.col("order_ts") < F.col("ends_at_local"))
        )
        .groupBy("campaign_code", "product_id")
        .agg(
            F.sum("sale_quantity").alias("units"),
            F.sum(
                F.when(F.col("promo_code") == F.col("campaign_code"), F.col("gross")).otherwise(0)
            ).alias("discountable_gross_ghs"),
            F.sum(
                F.when(F.col("promo_code") == F.col("campaign_code"), F.col("discount_ghs"))
                .otherwise(0)
            ).alias("campaign_discount_ghs"),
        )
    )


def publish(path: Path, payload: dict[str, object]) -> None:
    """Replace the previous export only after the complete JSON has been written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", delete=False) as handle:
        temporary = Path(handle.name)
        try:
            json.dump(payload, handle, separators=(",", ":"), default=str, allow_nan=False)
            handle.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def attach_availability(
    spark: SparkSession, namespace: str, lines: DataFrame
) -> tuple[DataFrame, int, int | None]:
    """Use latest order exports and matched, applied Finance request dates."""
    marked = lines.withColumn("eligible", F.col("status") != "cancelled")
    exported_on = F.to_date("exported_at")
    if "correction_reason" not in marked.columns:
        return marked.withColumn("known_on", exported_on), 0, None
    corrected = F.col("correction_reason").isNotNull()
    counts = marked.agg(
        F.count_if(corrected).alias("corrected"),
        F.count_if(corrected & F.col("eligible")).alias("eligible"),
    ).first()
    if counts is None or counts.corrected == 0:
        return marked.withColumn("known_on", exported_on), 0, None

    audit_id, audit = read_current_snapshot(spark, f"lake.{namespace}.finance_correction_audit")
    # Match the applied amount and reason as well as the key. A competing
    # request or a duplicate raw row must never supply this availability date.
    keys = ["order_id", "line_no", "discount_ghs", "correction_reason"]
    dated = audit.where(F.col("outcome") == "applied").select(
        "order_id", "line_no", "raised_on",
        F.col("correct_discount_ghs").alias("discount_ghs"),
        F.col("reason").alias("correction_reason"),
    ).groupBy(*keys).agg(
        F.count("*").alias("applied_requests"),
        F.max("raised_on").alias("correction_date"),
    )
    stamped = marked.join(F.broadcast(dated), keys, "left")
    invalid = corrected & (
        F.col("correction_date").isNull() | (F.col("applied_requests") != 1)
    )
    if stamped.where(invalid).limit(1).count():
        raise ValueError("A corrected line lacks a unique applied Finance request with a date")
    return (
        stamped.withColumn("known_on", F.greatest(exported_on, F.col("correction_date"))),
        counts.eligible,
        audit_id,
    )


def main() -> None:
    """Read the source snapshots, validate the aggregate export, and publish it."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export_dir", type=Path)
    parser.add_argument("--namespace", default="curated")
    parser.add_argument("--dataset", help="Optional label for the verified cohort export")
    parser.add_argument("--out", type=Path, default=Path("/home/jovyan/work/data/planner.json"))
    args = parser.parse_args()
    root: Path = args.export_dir
    namespace: str = args.namespace
    output: Path = args.out
    label: str | None = args.dataset
    if not re.fullmatch(r"[a-z][a-z0-9_]*", namespace):
        parser.error("--namespace must be a lowercase Iceberg identifier")
    if namespace == "curated" and root.resolve() != Path("/home/jovyan/data/history"):
        parser.error("the curated namespace requires the full export at /home/jovyan/data/history")

    spark = (
        SparkSession.builder.appName("flash-sale-planner-export")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        table = f"lake.{namespace}.order_lines"
        snapshot, lines = read_current_snapshot(spark, table)
        calendar, _ = read_promotions(spark, root / "reference/promotions.csv")
        catalogue, _ = read_products(spark, root / "reference/products.parquet")
        stamped, corrected_lines, audit_snapshot = attach_availability(spark, namespace, lines)
        # A late cancellation delays availability despite contributing zero to
        # the slot's orders, units, and revenue.
        orders = stamped.select(
            "order_id",
            "order_ts",
            "category",
            "product_id",
            "promo_code",
            "discount_ghs",
            (F.col("quantity") * F.col("unit_price_ghs")).alias("gross"),
            F.when(F.col("eligible") & (F.col("unit_price_ghs") > 0), F.col("quantity"))
            .otherwise(0).alias("sale_quantity"),
            "eligible",
            "known_on",
        ).withColumn("revenue", F.col("gross") - F.col("discount_ghs"))
        slots = slot_metrics(orders).orderBy("day", "start_hour", "category").collect()
        sku_rows = (
            campaign_products(orders, calendar).orderBy("campaign_code", "product_id").collect()
        )
        # Campaign SKU counts must add to the same two-hour slot units. This
        # catches boundary errors and any join that duplicates lines.
        units_by_slot = {(row.day, row.start_hour, row.category): row.units for row in slots}
        units_by_campaign: dict[str, int] = {}
        for row in sku_rows:
            units_by_campaign[row.campaign_code] = (
                units_by_campaign.get(row.campaign_code, 0) + row.units
            )
        campaigns = calendar.orderBy("starts_at_local", "promo_code").collect()
        for row in campaigns:
            start = row.starts_at_local
            end = row.ends_at_local
            if (
                (end - start).total_seconds() == 7200 and start.hour in START_HOURS
                and start == start.replace(minute=0, second=0, microsecond=0)
            ):
                units = units_by_slot.get((start.date(), start.hour, row.category), 0)
                if units != units_by_campaign.get(row.promo_code, 0):
                    raise ValueError(f"Campaign units do not reconcile for {row.promo_code}.")
        if not slots:
            raise ValueError(f"No supported slots found in {table}.")
        products = catalogue.select("product_id", "product_name", "category").orderBy(
            "product_id"
        ).collect()
        dataset = label or ("cohort_1 · full history" if namespace == "curated" else root.name)
        finance_snapshot = str(audit_snapshot) if audit_snapshot is not None else None
        publish(output, {
            "version": 1,
            "metadata": {
                "dataset": dataset,
                "order_snapshot": str(snapshot),
                "finance_audit_snapshot": finance_snapshot,
                "corrected_eligible_lines": corrected_lines,
                "history_start": HISTORY_START[:10],
                "history_end_exclusive": HISTORY_END[:10],
            },
            "slots": [row.asDict() for row in slots],
            "campaigns": [row.asDict() for row in campaigns],
            "campaign_products": [row.asDict() for row in sku_rows],
            "products": [row.asDict() for row in products],
        })
        print(f"Exported {len(slots):,} slots, {len(campaigns)} campaigns and "
              f"{len(sku_rows):,} campaign-product rows from {table} snapshot {snapshot}.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
