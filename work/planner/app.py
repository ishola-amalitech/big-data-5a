"""Streamlit review dashboard and Flash Sale Planner for Kloud Kart."""

from datetime import date, timedelta
import os
from pathlib import Path

import duckdb
import streamlit as st

from model import START_HOURS, Forecast, History, economics, forecast, stock_shortlist
from review import (
    benchmark_view,
    evidence_view,
    finance_view,
    history_view,
    promotion_view,
    recovery_view,
)


DEFAULT_INPUT = Path(__file__).resolve().parents[1] / "data/planner.json"
DISCOUNTS = (10, 15, 20, 25, 30, 40)


def money(value: float) -> str:
    """Format Ghana cedis consistently across the dashboard."""
    return f"GHS {value:,.0f}"


@st.cache_data(show_spinner=False)
def load_history(path: Path, modified_ns: int) -> History:
    """Refresh the dashboard cache when the aggregate export is replaced."""
    return History.read(path)


def scenario(
    label: str, target: date, hour: int, discount: int,
) -> tuple[date, int, int]:
    """Collect an editable two-hour slot and campaign discount."""
    st.subheader(label)
    day = st.date_input("Sale date", target, key=f"{label}_date")
    start = st.selectbox(
        "Two-hour slot · Ghana time",
        START_HOURS,
        index=START_HOURS.index(hour),
        format_func=lambda value: f"{value:02d}:00–{value + 2:02d}:00",
        key=f"{label}_time",
    )
    rate = st.selectbox(
        "Advertised discount",
        DISCOUNTS,
        index=DISCOUNTS.index(discount),
        format_func=lambda value: f"{value}%",
        key=f"{label}_discount",
    )
    return day, start, rate


def detail(
    history: History, prediction: Forecast, fixed_cost: float, cost_per_order: float | None,
) -> None:
    """Show the forecasts, their historical inputs, and the break-even arithmetic."""
    ordinary = prediction.ordinary
    costs = economics(prediction, fixed_cost, cost_per_order)
    if len(prediction.analogs) < 3:
        st.warning("Few comparable campaigns. The forecast range is based on thin evidence.")
    sales, orders, threshold = st.columns(3)
    sales.metric(
        "Sale revenue · central",
        money(prediction.revenue_ghs.central),
        f"{costs.extra_revenue_ghs:+,.0f} GHS vs ordinary",
        help="Revenue after recorded or modeled discounts. Pending and returned lines are included.",
    )
    orders.metric(
        "Sale orders · central",
        f"{prediction.orders.central:,.0f}",
        f"{costs.extra_orders:+,.0f} vs ordinary",
    )
    threshold.metric(
        "Cost ceiling per extra order",
        money(costs.cost_ceiling_ghs) if costs.cost_ceiling_ghs is not None else "Unavailable",
        help=(
            "(Extra revenue minus campaign costs) divided by extra orders. "
            "Assumes a common variable cost per order."
        ),
    )
    st.caption(
        f"Ordinary forecast uses {len(ordinary.days)} recent comparable windows. "
        f"The sale forecast uses {len(prediction.analogs)} past flash sales."
    )

    st.subheader("Revenue and orders")
    # Streamlit includes a partially typed Arrow array in its accepted data types.
    st.bar_chart(  # pyright: ignore[reportUnknownMemberType]
        {
            "Scenario": ["1 Ordinary", "2 Sale · low", "3 Sale · central", "4 Sale · high"],
            "Revenue (GHS)": [
                ordinary.revenue_ghs, prediction.revenue_ghs.low,
                prediction.revenue_ghs.central, prediction.revenue_ghs.high,
            ],
        },
        x="Scenario",
        y="Revenue (GHS)",
        x_label="",
    )
    st.dataframe(  # pyright: ignore[reportUnknownMemberType]
        [
            {
                "Measure": name,
                "Ordinary": f"{normal:,.0f}",
                "Sale low": f"{band.low:,.0f}",
                "Sale central": f"{band.central:,.0f}",
                "Sale high": f"{band.high:,.0f}",
            }
            for name, normal, band in (
                ("Orders", ordinary.orders, prediction.orders),
                ("Units", ordinary.units, prediction.units),
            )
        ],
        hide_index=True,
    )
    st.caption("Low and high come from the middle 80% of historical scenarios.")
    if costs.cost_ceiling_ghs is None:
        st.info(
            "A cost ceiling requires positive extra orders and enough extra revenue "
            "to cover the entered campaign cost."
        )
    if costs.modeled_change_ghs is not None:
        st.write(f"Modeled change in contribution under your costs · {money(costs.modeled_change_ghs)}")
        if costs.extra_orders_needed is None:
            st.write("Extra orders needed · unavailable at this cost and modeled revenue per sale order.")
        else:
            st.write(f"Extra orders needed to break even · {costs.extra_orders_needed:,}")

    st.subheader("Products to check before the sale")
    products = stock_shortlist(history, prediction)
    if products:
        st.dataframe(  # pyright: ignore[reportUnknownMemberType]
            [
                {
                    "Product": row.product,
                    "Units low": round(row.units.low),
                    "Units central": round(row.units.central),
                    "Units high": round(row.units.high),
                    "Campaigns with sales": row.campaigns_with_units,
                }
                for row in products
            ],
            hide_index=True,
        )
    else:
        st.write("Comparable sales support a category total. Product-level history is thin.")
    st.caption("Compare these recorded-sales forecasts with stock on hand and scheduled deliveries.")

    with st.expander("Similar campaigns and ordinary comparison dates"):
        st.dataframe(  # pyright: ignore[reportUnknownMemberType]
            [
                {
                    "Campaign": row.campaign.code,
                    "Start": row.campaign.start.strftime("%d %b %Y %H:%M"),
                    "Advertised discount": f"{row.campaign.discount_pct}%",
                    "Orders": row.recorded.orders,
                    "Ordinary orders": f"{row.ordinary.orders:,.0f}",
                    "Revenue after discounts": money(row.recorded.revenue_ghs),
                    "Ordinary revenue": money(row.ordinary.revenue_ghs),
                }
                for row in prediction.analogs
            ],
            hide_index=True,
        )
        st.write("Ordinary comparison dates")
        st.write(", ".join(day.isoformat() for day in ordinary.days))


def planner_view() -> None:
    """Load the pinned aggregate export and render side-by-side scenarios."""
    st.header("Flash Sale Planner")
    st.markdown("Compare two sale plans using ordinary trading days and similar past campaigns.")
    path = Path(os.environ.get("PLANNER_DATA", str(DEFAULT_INPUT)))
    try:
        history = load_history(path, path.stat().st_mtime_ns)
    except FileNotFoundError:
        st.error("Planner data is missing. Run the Spark export described in the README, then refresh.")
        return
    except (ValueError, KeyError, TypeError, OSError) as error:
        st.error(f"Could not read the aggregate planner export. Rebuild it and try again. {error}")
        return
    st.caption(
        f"{history.metadata['dataset']}  ·  History through "
        f"{history.end - timedelta(days=1):%d %b %Y}  ·  "
        f"Iceberg snapshot {history.metadata['order_snapshot']}"
    )
    if history.metadata["corrected_eligible_lines"] == 0:
        st.info("This snapshot has no applied Finance corrections on eligible lines.")

    as_of_default = history.end + timedelta(days=2)
    first_friday = as_of_default + timedelta(days=(4 - as_of_default.weekday()) % 7)
    with st.expander("Planning assumptions", expanded=True):
        category = st.selectbox(
            "Category",
            history.categories,
            index=history.categories.index("Fashion") if "Fashion" in history.categories else 0,
        )
        as_of = st.date_input("Use data available before", as_of_default)
        fixed_cost = st.number_input("Campaign cost assumption (GHS)", min_value=0.0, value=0.0, step=500.0)
        enter_cost = st.checkbox("Add an assumed variable cost per order")
        cost_per_order = st.number_input(
            "Variable cost per order assumption (GHS)",
            min_value=0.0,
            value=0.0,
            step=10.0,
            disabled=not enter_cost,
        )
        st.caption("Actual procurement and fulfillment costs require Finance inputs.")

    first, second = st.columns(2)
    with first:
        a = scenario("Plan A", first_friday, 18, 20)
    with second:
        b = scenario("Plan B", first_friday + timedelta(days=1), 18, 25)
    st.caption(
        "Discount scenarios reprice coded campaign lines and hold order volume fixed for the same slot. "
        "All sales forecasts are based on recorded orders."
    )
    forecasts: list[Forecast | None] = []
    for target, hour, rate in (a, b):
        prediction = forecast(history, category, target, hour, rate, as_of) if target >= as_of else None
        forecasts.append(prediction)
    if all(result is not None for result in forecasts):
        summary: list[dict[str, str]] = []
        for label, result in zip(("Plan A", "Plan B"), forecasts, strict=True):
            if result is None:
                continue
            costs = economics(result, fixed_cost, cost_per_order if enter_cost else None)
            summary.append({
                "Plan": label,
                "Ordinary revenue": money(result.ordinary.revenue_ghs),
                "Sale revenue range": f"{money(result.revenue_ghs.low)}–{money(result.revenue_ghs.high)}",
                "Central sale revenue": money(result.revenue_ghs.central),
                "Extra orders": f"{costs.extra_orders:+,.0f}",
                "Cost ceiling per extra order": (
                    money(costs.cost_ceiling_ghs) if costs.cost_ceiling_ghs is not None else "Unavailable"
                ),
            })
        st.dataframe(summary, hide_index=True)  # pyright: ignore[reportUnknownMemberType]
    st.caption("Use refreshed trading history for future business decisions.")
    tabs = st.tabs(["Plan A details", "Plan B details"])
    for tab, plan, result in zip(tabs, (a, b), forecasts, strict=True):
        with tab:
            if plan[0] < as_of:
                st.warning("The sale date needs to be on or after the information cutoff.")
            elif result is None:
                st.warning(
                    "This slot has too little available ordinary or campaign history for a forecast."
                )
            else:
                detail(history, result, fixed_cost, cost_per_order if enter_cost else None)


def main() -> None:
    """Render the selected view so missing inputs stay local to their own tab."""
    st.set_page_config(page_title="Kloud Kart · Lab Review", layout="wide")
    st.title("Kloud Kart Lab Review")
    views = {
        "Curated history": history_view,
        "Promotion report": promotion_view,
        "Schema & Finance": finance_view,
        "Benchmarks": benchmark_view,
        "Recovery": recovery_view,
        "Flash Sale Planner": planner_view,
        "Lab evidence": evidence_view,
    }
    tabs = st.tabs(list(views), key="review_tab", on_change="rerun")
    for tab, render in zip(tabs, views.values(), strict=True):
        if tab.open:
            with tab:
                try:
                    render()
                except FileNotFoundError as error:
                    st.info(f"Missing demo input: {error.filename}. See the setup commands in the README.")
                except (duckdb.Error, OSError) as error:
                    st.error(f"Unable to query this view. Check its exported inputs and refresh. {error}")


if __name__ == "__main__":
    main()
