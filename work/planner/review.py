"""Read-only dashboard queries over the lab's aggregate exports."""

from datetime import date, timedelta
import os
from pathlib import Path
import re
from typing import Any

import duckdb
import streamlit as st


ROOT = Path(__file__).resolve().parents[2]
REVIEW_PATH = ROOT / "work/data/review.json"
BENCHMARK_PATH = ROOT / "work/data/benchmarks"

# The relation names below are fixed by the application. The file path and
# widget choices are bound parameters, including campaign codes and dates.
HISTORY = "SELECT unnest(history, recursive := true) FROM read_json(?)"
PROMOTIONS = "SELECT unnest(promotions, recursive := true) FROM read_json(?)"
FINANCE = "SELECT unnest(finance, recursive := true) FROM read_json(?)"
type QueryRow = dict[str, Any]

BENCHMARK_PROFILES = {
    "DuckDB · 4 CPUs / 6 GiB": "duck-matched",
    "DuckDB · 2 CPUs / 2 GiB": "duck-laptop",
}


@st.cache_data(show_spinner=False)
def query(
    sql: str, parameters: tuple[str, ...], input_versions: tuple[tuple[str, int, int], ...],
) -> list[QueryRow]:
    """Return a result from a private DuckDB connection and cache per file version."""
    with duckdb.connect(":memory:") as connection:
        cursor = connection.execute(sql, list(parameters))
        columns = [column[0] for column in cursor.description]
        return [dict(zip(columns, values, strict=True)) for values in cursor.fetchall()]


def read_query(sql: str, files: tuple[Path, ...], *filters: str) -> list[QueryRow]:
    """Refresh cached queries when an input file is replaced or edited."""
    versions: list[tuple[str, int, int]] = []
    for path in files:
        info = path.stat()
        versions.append((str(path), info.st_mtime_ns, info.st_size))
    return query(sql, (*map(str, files), *filters), tuple(versions))


def review_query(sql: str, *filters: str) -> list[QueryRow]:
    """Query one section of the Spark snapshot export."""
    path = Path(os.environ.get("REVIEW_DATA", str(REVIEW_PATH)))
    return read_query(sql, (path,), *filters)


def show_frame(frame: list[QueryRow]) -> None:
    """Display query results with named columns and no implicit row index."""
    st.dataframe(frame, hide_index=True)  # pyright: ignore[reportUnknownMemberType]


def provenance(*columns: str) -> None:
    """Put the relevant Iceberg version identifiers beside each result."""
    # Only fixed field names from the application are interpolated.
    selected = ", ".join(("dataset", "spark_application", *columns))
    row = review_query(f"SELECT {selected} FROM read_json(?)")[0]
    st.caption(" · ".join(f"{key.replace('_', ' ')} {row[key]}" for key in row))


def history_view() -> None:
    """Explore the curated events and order lines with a read-only daily query."""
    st.header("Curated history")
    provenance("event_snapshot", "order_snapshot")
    bounds = review_query(f"""
        SELECT min(day)::DATE AS first_day, max(day)::DATE AS last_day,
               list(DISTINCT category ORDER BY category) AS categories
        FROM ({HISTORY})
    """)[0]
    first_day: date = bounds["first_day"]
    last_day: date = bounds["last_day"]
    inputs, categories = st.columns(2)
    period = inputs.selectbox("Period · Ghana time", ("March 2026", "Latest 90 days", "Custom dates"))
    category_options: list[str] = bounds["categories"]
    category = categories.selectbox("Category", ("All categories", *category_options))
    if period == "March 2026":
        start, end = date(2026, 3, 1), date(2026, 3, 31)
    else:
        start, end = max(first_day, last_day - timedelta(days=89)), last_day
    if period == "Custom dates":
        dates = st.date_input("Start and end dates · Ghana time", (start, end),
                              min_value=first_day, max_value=last_day)
        if len(dates) != 2:
            st.info("Choose both dates to run the query.")
            return
        start, end = dates
    sql = f"""
        SELECT day::DATE AS day, sum(events)::BIGINT AS events,
               sum(views)::BIGINT AS views, sum(cart_adds)::BIGINT AS cart_adds,
               sum(purchases)::BIGINT AS purchases, sum(order_lines)::BIGINT AS order_lines,
               sum(revenue_ghs::DECIMAL(20, 2)) AS revenue_ghs
        FROM ({HISTORY})
        WHERE day::DATE BETWEEN ?::DATE AND ?::DATE
          AND (? = 'All categories' OR category = ?)
        GROUP BY day ORDER BY day
    """
    daily = review_query(sql, start.isoformat(), end.isoformat(), category, category)
    event_count, line_count, revenue = st.columns(3)
    event_count.metric("Shopper events", f"{sum(row['events'] for row in daily):,.0f}")
    line_count.metric("Order lines", f"{sum(row['order_lines'] for row in daily):,.0f}")
    revenue.metric("Revenue after discounts", f"GHS {sum(row['revenue_ghs'] for row in daily):,.2f}")
    st.caption(
        f"{start:%d %b %Y} to {end:%d %b %Y}, inclusive. "
        "Order lines count all curated lines. Revenue excludes cancelled lines. "
        "Each source is aggregated to day and category before joining."
    )
    if daily:
        st.line_chart(  # pyright: ignore[reportUnknownMemberType]
            {
                "day": [row["day"] for row in daily],
                "Revenue (GHS)": [float(row["revenue_ghs"]) for row in daily],
            },
            x="day",
            y="Revenue (GHS)",
        )
    else:
        st.info("No daily rows for this period and category.")
    show_frame(daily)
    with st.expander("Show the daily query"):
        st.code(sql.strip(), language="sql")


def promotion_view() -> None:
    """Query the published report and show each campaign alongside its comparison."""
    st.header("Promotion report")
    provenance("report_snapshot")
    catalogue = review_query(f"""
        SELECT promo_code, category, starts_at_local, promotion_revenue_ghs::DECIMAL(20, 2)
                   AS promotion_revenue_ghs, baseline_revenue_ghs::DECIMAL(20, 2)
                   AS baseline_revenue_ghs, baseline_status
        FROM ({PROMOTIONS}) ORDER BY starts_at_local, promo_code
    """)
    categories = sorted({str(row["category"]) for row in catalogue})
    category = st.selectbox("Category", ("All campaigns", *categories), key="report_category")
    visible = [
        row for row in catalogue if category == "All campaigns" or row["category"] == category
    ]
    codes = [str(row["promo_code"]) for row in visible]
    campaign = st.selectbox("Promotion", codes,
                            index=codes.index("FS2603A") if "FS2603A" in codes else 0)
    result = review_query(f"""
        SELECT * REPLACE (
            promotion_revenue_ghs::DECIMAL(20, 2) AS promotion_revenue_ghs,
            baseline_revenue_ghs::DECIMAL(20, 2) AS baseline_revenue_ghs
        ) FROM ({PROMOTIONS}) WHERE promo_code = ?
    """, campaign)[0]
    st.write(f"Sale · {result['starts_at_local']} to {result['ends_at_local']} Ghana time")
    st.caption(
        "The ordinary-day window uses the same category and Ghana-local hours one week earlier. "
        "Differences are observed sales comparisons."
    )
    status = str(result["baseline_status"])
    if status == "available":
        st.write(f"Ordinary day · {result['baseline_start']} to {result['baseline_end']} Ghana time")
        revenue_lift = result["revenue_ghs_lift_pct"]
        if revenue_lift is not None:
            st.metric("Observed revenue lift", f"{float(revenue_lift):+,.2f}%")
    else:
        reason = {
            "outside_history": "the prior-week window falls outside the export",
            "storefront_cutover": "the prior-week window overlaps the storefront cutover",
            "overlapping_promotion": "the prior-week window overlaps another promotion",
        }.get(status, status)
        st.info(f"Ordinary-day figures are unavailable because {reason}.")
    rows: list[QueryRow] = []
    for label, field in (
        ("Views", "views"), ("Cart adds", "cart_adds"), ("Purchases", "purchases"),
        ("Orders", "orders"), ("Revenue (GHS)", "revenue_ghs"),
    ):
        actual, ordinary = result[f"promotion_{field}"], result[f"baseline_{field}"]
        number_format = ",.2f" if field == "revenue_ghs" else ",.0f"
        rows.append({
            "Measure": label,
            "Sale": format(actual, number_format),
            "Ordinary day": format(ordinary, number_format) if ordinary is not None else "—",
            "Difference": (
                format(actual - ordinary, "+" + number_format)
                if ordinary is not None else "—"
            ),
        })
    show_frame(rows)
    with st.expander(f"Browse {len(visible)} campaigns"):
        show_frame(visible)


def finance_view() -> None:
    """Query both saved Finance versions for any promotion and inspect the schema."""
    st.header("Schema evolution and time travel")
    versions = review_query(f"""
        SELECT version, order_snapshot::VARCHAR AS order_snapshot,
               report_snapshot::VARCHAR AS report_snapshot
        FROM ({FINANCE}) ORDER BY version = 'After'
    """)
    options = ("Side by side", "Before", "After")
    version = st.radio("Finance version", options, horizontal=True)
    choices = review_query(f"""
        SELECT DISTINCT p.unnest.promo_code AS promo_code
        FROM ({FINANCE}), UNNEST(promotions) AS p ORDER BY promo_code
    """)
    codes = [str(row["promo_code"]) for row in choices]
    campaign = st.selectbox("Promotion", codes, index=codes.index("FS2603A") if "FS2603A" in codes else 0,
                            key="finance_campaign")
    sql = f"""
        SELECT version, report_snapshot::VARCHAR AS report_snapshot,
               p.unnest.promotion_orders AS orders,
               p.unnest.promotion_revenue_ghs::DECIMAL(20, 2) AS revenue_ghs
        FROM ({FINANCE}), UNNEST(promotions) AS p
        WHERE p.unnest.promo_code = ? AND (? = 'Side by side' OR version = ?)
        ORDER BY version = 'After'
    """
    selected = review_query(sql, campaign, version, version)
    if len(selected) == 2:
        before, after = (row["revenue_ghs"] for row in selected)
        st.metric("Revenue change after Finance corrections", f"GHS {after - before:+,.2f}")
    show_frame(selected)

    st.subheader("Order-line schema")
    schema = review_query(f"""
        SELECT s.unnest.column AS column_name,
               max(s.unnest.type) FILTER (WHERE version = 'Before') AS "Before",
               max(s.unnest.type) FILTER (WHERE version = 'After') AS "After",
               bool_or(s.unnest.nullable) FILTER (WHERE version = 'After') AS "Nullable after"
        FROM ({FINANCE}), UNNEST(schema) AS s GROUP BY column_name
        ORDER BY column_name <> 'correction_reason', column_name
    """)
    coverage = review_query(f"""
        SELECT sum(r.unnest.order_lines)::BIGINT AS corrected_lines
        FROM ({FINANCE}), UNNEST(reason_coverage) AS r
        WHERE version = 'After' AND r.unnest.has_reason
    """)
    st.caption(
        f"The nullable correction reason is populated on "
        f"{coverage[0]['corrected_lines']:,} lines in the after snapshot."
    )
    show_frame(versions)
    with st.expander("Compare schema fields and partition layouts", expanded=True):
        show_frame(schema)
        st.markdown(
            "Shopper events and order lines originally partitioned files by month. "
            "New writes use day and category. Iceberg can query files from both layouts together."
        )
    with st.expander("Show how Spark read the archived report"):
        for row in versions:
            st.code(
                "SELECT promo_code, promotion_orders, promotion_revenue_ghs\n"
                f"FROM lake.curated.promotion_performance VERSION AS OF {row['report_snapshot']}",
                language="sql",
            )


def evidence_table(path: str, heading: str) -> None:
    """Show the recorded table directly from its source report."""
    content = (ROOT / path).read_text(encoding="utf-8")
    section = content.split(heading + "\n", 1)[1]
    section = re.split(r"^#{1,6} ", section, maxsplit=1, flags=re.MULTILINE)[0]
    tables = re.finditer(r"(?:^\|.*\n?)+", section, flags=re.MULTILINE)
    for table in tables:
        st.markdown(table[0].strip())
    st.caption(f"Source · {path}")


def benchmark_view() -> None:
    """Query and reconcile the saved Spark and DuckDB promotion workload outputs."""
    st.header("Benchmark results")
    st.write(
        "The timing table comes from the pinned Docker runs. The query below "
        "compares their saved promotion outputs using the supplied Pandas metric rules."
    )
    evidence_table("docs/06_benchmark_workload.md", "## Measured promotion workloads")
    volume = st.radio("Input volume", ("Current", "Triple"), horizontal=True)
    profile = st.selectbox("Compare Spark 4 CPUs / 6 GiB with", tuple(BENCHMARK_PROFILES))
    directory = Path(os.environ.get("BENCHMARK_DATA_DIR", str(BENCHMARK_PATH)))
    dataset = "history" if volume == "Current" else "history-3x-benchmark"
    files = (
        directory / f"lab5a-spark-{dataset}.csv",
        directory / f"lab5a-{BENCHMARK_PROFILES[profile]}-{dataset}.csv",
    )
    if not all(path.is_file() for path in files):
        st.info("Copy benchmark CSVs to work/data/benchmarks or reproduce the runs in the workload report.")
    else:
        # Fix the measured fields' types. A full join retains missing keys and
        # IS DISTINCT FROM detects unequal values even when one value is null.
        source = """read_csv(?, types = {
            'promo_code': 'VARCHAR', 'category': 'VARCHAR', 'starts_at': 'TIMESTAMP',
            'views': 'BIGINT', 'cart_adds': 'BIGINT', 'purchases': 'BIGINT',
            'orders': 'BIGINT', 'revenue_ghs': 'DECIMAL(20, 2)', 'view_to_buy': 'DECIMAL(20, 4)'
        })"""
        measures = ("category", "starts_at", "views", "cart_adds", "purchases",
                    "orders", "revenue_ghs", "view_to_buy")
        compare = " OR\n                   ".join(
            f"s.{field} IS DISTINCT FROM d.{field}" for field in measures
        )
        sql = f"""
            SELECT coalesce(s.promo_code, d.promo_code) AS promo_code,
                   coalesce(s.category, d.category) AS category,
                   s.views AS spark_views, d.views AS duckdb_views,
                   s.orders AS spark_orders, d.orders AS duckdb_orders,
                   s.revenue_ghs AS spark_revenue_ghs, d.revenue_ghs AS duckdb_revenue_ghs,
                   s.promo_code IS NULL OR d.promo_code IS NULL OR
                   {compare} AS differs
            FROM {source} s FULL JOIN {source} d USING (promo_code)
            ORDER BY promo_code
        """
        result = read_query(sql, files)
        mismatches = sum(bool(row["differs"]) for row in result)
        matched_count = len({row["promo_code"] for row in result})
        if mismatches or len(result) != 74 or matched_count != 74:
            st.warning(
                f"{mismatches} differing rows across {matched_count} distinct promotion codes "
                f"and {len(result)} joined rows. The expected result is 74 matching codes."
            )
        else:
            st.success("All 74 promotions agree on timestamp, category, counts, revenue and conversion.")
        campaign = st.selectbox("Inspect a promotion", ("All promotions", *(str(row["promo_code"]) for row in result)))
        show_frame([
            row for row in result if campaign == "All promotions" or row["promo_code"] == campaign
        ])
        st.caption(f"Compared {files[0].name} and {files[1].name}")
        with st.expander("Show the reconciliation query"):
            st.code(sql.strip(), language="sql")

    st.subheader("Curated rebuild targets")
    st.markdown(
        "The full rebuild through Finance corrections took **1,867.692 s** with a target under "
        "**1,200 s**. The default March repair took **254.654 s** with a target under **180 s**. "
        "Both missed their targets."
    )
    evidence_table("docs/01_runtime_report.md", "### Full-cohort March repair")
    with st.expander("Spark task evidence"):
        evidence_table("docs/01_runtime_report.md", "## Spark task evidence for the equivalent promotion query")
    with st.expander("Adwoa’s 90-day layout experiment"):
        evidence_table("docs/01_runtime_report.md", "## Should we rewrite the last 90 days?")


def recovery_view() -> None:
    """Show verified recovery outcomes from the disposable lab tables."""
    st.header("Maintenance and recovery")
    st.caption("Saved rehearsal evidence from lake.recovery_m6a")
    evidence_table("docs/01_runtime_report.md", "## Iceberg maintenance rehearsal")
    for path, title in (
        ("postmortems/01-interrupted-iceberg-write.md", "Interrupted write"),
        ("postmortems/02-unsupported-clickstream-schema.md", "Unsupported clickstream schema"),
    ):
        with st.expander(title):
            st.markdown(report_text(path))
            st.caption(f"Source · {path}")


def report_text(path: str) -> str:
    """Keep report prose readable in Streamlit while retaining link labels."""
    content = (ROOT / path).read_text(encoding="utf-8")
    return re.sub(r"\[([^\]]+)\]\([^\n)]+\)", r"\1", content)


def evidence_view() -> None:
    """Show Nana's recommendation and the original input and runtime evidence."""
    st.header("Lab evidence")
    with st.expander("Decision memo for Nana", expanded=True):
        st.markdown(report_text("docs/07_nana_decision_memo.md"))
        st.caption("Source · docs/07_nana_decision_memo.md")
    with st.expander("Pandas laptop baseline"):
        evidence_table("docs/01_runtime_report.md", "### Pandas baseline with `cohort_1`")
    with st.expander("Full export inventory"):
        evidence_table("docs/02_data_findings.md", "### Full export inventory")
    with st.expander("Raw data reconciliation"):
        evidence_table("docs/02_data_findings.md", "### Reconciliation and decision risk")
