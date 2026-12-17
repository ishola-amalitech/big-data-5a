"""Run Adwoa's raw promotion workload in Spark SQL or DuckDB.

Validate the supported raw schemas, project the same columns in each engine,
execute shared aggregation SQL, and publish the common aggregate CSV contract.
"""

import argparse
import csv
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import TYPE_CHECKING

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from parquet_source import inventory_parquet, read_parquet
from read_clickstream import SOURCE_SCHEMAS as EVENT_SCHEMAS
from read_orders import SOURCE_SCHEMAS as ORDER_SCHEMAS
from read_reference import PRODUCTS_SCHEMA

if TYPE_CHECKING:
    import duckdb


FIELDS = ("promo_code", "category", "starts_at", "views", "cart_adds", "purchases", "orders",
          "revenue_ghs", "view_to_buy")
type Promotion = tuple[str, str, datetime, datetime]
type WindowDay = tuple[str, str, datetime, datetime, date]
type MetricRow = tuple[str, str, datetime, int, int, int, int, Decimal]

# Joining on date keeps the candidate set small. The timestamp predicate
# provides the exact boundaries, including any cross-midnight window.
REPORT_SQL = """
WITH event_counts AS (
    SELECT /*+ BROADCAST(w, product) */ w.promo_code,
           COUNT(CASE WHEN e.event_type = 'page_view' THEN 1 END) AS views,
           COUNT(CASE WHEN e.event_type = 'cart_add' THEN 1 END) AS cart_adds,
           COUNT(CASE WHEN e.event_type = 'purchase' THEN 1 END) AS purchases
    FROM benchmark_events e
    JOIN benchmark_windows w
      ON CAST(e.event_ts AS DATE) = w.window_day
     AND e.event_ts >= w.starts_at AND e.event_ts < w.ends_at
    LEFT JOIN benchmark_products product ON e.product_id = product.product_id
    WHERE e.event_type IN ('page_view', 'cart_add', 'purchase')
      AND (w.category = 'ALL' OR w.category = product.category)
    GROUP BY w.promo_code
), sale_totals AS (
    SELECT /*+ BROADCAST(w, product) */ w.promo_code,
           COUNT(DISTINCT o.order_id) AS orders,
           SUM(o.quantity * o.unit_price_ghs - o.discount_ghs) AS revenue_ghs
    FROM benchmark_orders o
    JOIN benchmark_windows w
      ON CAST(o.order_ts AS DATE) = w.window_day
     AND o.order_ts >= w.starts_at AND o.order_ts < w.ends_at
    LEFT JOIN benchmark_products product ON o.product_id = product.product_id
    WHERE (o.status IS NULL OR o.status <> 'cancelled')
      AND (w.category = 'ALL' OR w.category = product.category)
    GROUP BY w.promo_code
)
SELECT promo.promo_code, promo.category, promo.starts_at,
       COALESCE(e.views, 0), COALESCE(e.cart_adds, 0), COALESCE(e.purchases, 0),
       COALESCE(s.orders, 0), CAST(COALESCE(s.revenue_ghs, 0) AS DECIMAL(30, 2))
FROM benchmark_promotions promo
LEFT JOIN event_counts e ON promo.promo_code = e.promo_code
LEFT JOIN sale_totals s ON promo.promo_code = s.promo_code
ORDER BY promo.starts_at, promo.promo_code
"""


def read_calendar(path: Path) -> list[Promotion]:
    """Read the typed calendar once with the common two-engine contract."""
    # CSV shape and all types are explicit. Revenue benchmarking only uses
    # the referenced fields, while the parser still validates the source row.
    fields = [
        "promo_code", "promo_name", "category", "hero_product_id", "discount_pct",
        "starts_at_local", "ends_at_local",
    ]
    rows: list[Promotion] = []
    codes: set[str] = set()
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != fields:
            raise ValueError(f"{path}: unexpected promotion calendar header")
        for row in reader:
            if len(row) != len(fields):
                raise ValueError(f"{path}:{reader.line_num}: wrong field count")
            code, _, category, product, discount, start, end = row
            int(product)
            int(discount)
            left, right = (datetime.strptime(stamp, "%Y-%m-%d %H:%M") for stamp in (start, end))
            if not code.strip() or code in codes or not category.strip() or left >= right:
                raise ValueError(f"{path}:{reader.line_num}: invalid calendar key or time window")
            codes.add(code)
            rows.append((code, category, left, right))
    if not rows:
        raise ValueError(f"{path}: no promotion windows")
    return rows


def window_days(calendar: list[Promotion]) -> list[WindowDay]:
    """Enumerate every date containing part of each half-open calendar window."""
    rows: list[WindowDay] = []
    for code, category, start, end in calendar:
        day = start.date()
        last = (end - timedelta(microseconds=1)).date()
        while day <= last:
            rows.append((code, category, start, end, day))
            day += timedelta(days=1)
    return rows


def run_spark(
    calendar: list[Promotion],
    events: dict[str, list[Path]],
    orders: dict[str, list[Path]],
    products: list[Path],
) -> list[MetricRow]:
    """Use explicit per-era Spark schemas and register the common SQL inputs."""
    spark = (
        SparkSession.builder.appName("lab5a-raw-promotion-benchmark")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark application: {spark.sparkContext.applicationId}", flush=True)
        event_tables = [
            read_parquet(spark, EVENT_SCHEMAS[era], files).select(
                "product_id", "event_type", F.col("event_ts").cast("timestamp_ntz").alias("event_ts")
            )
            for era, files in events.items() if files
        ]
        order_tables = [
            read_parquet(spark, ORDER_SCHEMAS[era], files).select(
                "order_id", "product_id", "order_ts", "quantity", "unit_price_ghs",
                "discount_ghs", "status",
            )
            for era, files in orders.items() if files
        ]
        for name, frames in (("benchmark_events", event_tables), ("benchmark_orders", order_tables)):
            combined = frames[0]
            for frame in frames[1:]:
                combined = combined.unionByName(frame)
            combined.createOrReplaceTempView(name)
        read_parquet(spark, PRODUCTS_SCHEMA, products).select(
            "product_id", "category"
        ).createOrReplaceTempView("benchmark_products")
        # Parse the calendar's wall-clock values as NTZ, independent of the
        # Python driver's own time zone.
        schema = T.StructType([
            T.StructField("promo_code", T.StringType()),
            T.StructField("category", T.StringType()),
            T.StructField("starts_at", T.TimestampNTZType()),
            T.StructField("ends_at", T.TimestampNTZType()),
        ])
        spark.createDataFrame(calendar, schema).createOrReplaceTempView("benchmark_promotions")
        day_schema = T.StructType([*schema.fields, T.StructField("window_day", T.DateType())])
        spark.createDataFrame(window_days(calendar), day_schema).createOrReplaceTempView(
            "benchmark_windows"
        )
        report: DataFrame = spark.sql(REPORT_SQL)  # pyright: ignore[reportUnknownMemberType]
        return [
            (row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7])
            for row in report.collect()
        ]
    finally:
        spark.stop()


def duckdb_scan(
    connection: "duckdb.DuckDBPyConnection", name: str, groups: list[list[Path]], projection: str
) -> None:
    """Scan validated era groups independently with explicit projected types."""
    views: list[str] = []
    for files in groups:
        if not files:
            continue
        view = f"{name}_{len(views)}"
        connection.read_parquet(
            [str(path) for path in files], hive_partitioning=False, union_by_name=False
        ).project(projection).create_view(view)
        views.append(view)
    query = " UNION ALL ".join(f"SELECT * FROM {view}" for view in views)
    connection.execute(f"CREATE VIEW {name} AS {query}")


def run_duckdb(
    calendar: list[Promotion],
    events: dict[str, list[Path]],
    orders: dict[str, list[Path]],
    products: list[Path],
    threads: int,
    memory: str,
) -> list[MetricRow]:
    """Use DuckDB's vectorized reads with bounded working memory and disk spill."""
    import duckdb

    with TemporaryDirectory(prefix="lab5a-duckdb-") as temporary:
        with duckdb.connect(config={
            "threads": str(threads), "memory_limit": memory, "temp_directory": temporary,
            "TimeZone": "UTC", "preserve_insertion_order": "false",
        }) as connection:
            print(f"DuckDB {duckdb.__version__}, threads={threads}, memory_limit={memory}", flush=True)
            duckdb_scan(
                connection, "benchmark_events", list(events.values()),
                "CAST(product_id AS INTEGER) AS product_id, CAST(event_type AS VARCHAR) AS event_type, "
                "CAST(event_ts AS TIMESTAMP) AS event_ts",
            )
            duckdb_scan(
                connection, "benchmark_orders", list(orders.values()),
                "CAST(order_id AS VARCHAR) AS order_id, CAST(product_id AS INTEGER) AS product_id, "
                "CAST(order_ts AS TIMESTAMP) AS order_ts, CAST(quantity AS INTEGER) AS quantity, "
                "CAST(unit_price_ghs AS DECIMAL(12,2)) AS unit_price_ghs, "
                "CAST(discount_ghs AS DECIMAL(12,2)) AS discount_ghs, CAST(status AS VARCHAR) AS status",
            )
            duckdb_scan(
                connection, "benchmark_products", [products],
                "CAST(product_id AS INTEGER) AS product_id, CAST(category AS VARCHAR) AS category",
            )
            fields: list[tuple[str, pa.DataType]] = [
                ("promo_code", pa.string()), ("category", pa.string()),
                ("starts_at", pa.timestamp("us")), ("ends_at", pa.timestamp("us")),
            ]
            connection.register("benchmark_promotions", pa.Table.from_arrays(
                [pa.array(values, type=data_type) for values, (_, data_type) in
                 zip(zip(*calendar, strict=True), fields, strict=True)],
                schema=pa.schema(fields),
            ))
            day_fields = [*fields, ("window_day", pa.date32())]
            connection.register("benchmark_windows", pa.Table.from_arrays(
                [pa.array(values, type=data_type) for values, (_, data_type) in
                 zip(zip(*window_days(calendar), strict=True), day_fields, strict=True)],
                schema=pa.schema(day_fields),
            ))
            return [
                (row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7])
                for row in connection.execute(REPORT_SQL).fetchall()
            ]


def publish(path: Path, rows: list[MetricRow], expected: int) -> None:
    """Publish a complete aggregate once and retain blank zero-view ratios."""
    if len(rows) != expected or len({row[0] for row in rows}) != expected:
        raise ValueError(f"Expected {expected} report rows with distinct promotion codes")
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", newline="", delete=False) as handle:
        temporary = Path(handle.name)
        try:
            writer = csv.writer(handle)
            writer.writerow(FIELDS)
            for row in rows:
                views, purchases = row[3], row[5]
                ratio = (
                    (Decimal(purchases) / views).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
                    if views else None
                )
                writer.writerow((*row, ratio))
            handle.close()
            # Both files are in the same directory. Linking publishes the
            # completed CSV atomically and fails if another writer got there first.
            path.hardlink_to(temporary)
        finally:
            temporary.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", required=True, choices=("spark", "duckdb"))
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--threads", type=int, default=2, help="DuckDB worker count")
    parser.add_argument("--memory", default="1200MiB", help="DuckDB internal memory limit")
    args = parser.parse_args()
    root = Path(args.data).resolve()
    output = Path(args.out).resolve()
    if output.is_relative_to(root):
        parser.error("choose a report path outside the raw export")
    if output.exists():
        parser.error(f"report already exists at {output}. Choose a new output path.")
    calendar = read_calendar(root / "reference/promotions.csv")
    events, event_count = inventory_parquet(root / "clickstream", "clickstream", EVENT_SCHEMAS)
    orders, order_count = inventory_parquet(root / "orders", "orders", ORDER_SCHEMAS)
    products, _ = inventory_parquet(
        root / "reference/products.parquet", "products", {"catalogue": PRODUCTS_SCHEMA}
    )
    paths = [path for groups in (events, orders, products) for files in groups.values() for path in files]
    print(
        f"{sum(event_count.values())} event rows, {sum(order_count.values())} order rows, "
        f"{len(paths)} Parquet files, {sum(path.stat().st_size for path in paths)} Parquet bytes",
        flush=True,
    )
    if args.engine == "spark":
        rows = run_spark(calendar, events, orders, products["catalogue"])
    else:
        rows = run_duckdb(calendar, events, orders, products["catalogue"], args.threads, args.memory)
    publish(output, rows, len(calendar))
    print(f"Published {len(rows)} promotion rows to {output}", flush=True)


if __name__ == "__main__":
    main()
