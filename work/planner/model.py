"""Turn aggregate two-hour sales and campaign history into planner scenarios.

The input is the aggregate JSON from export_planner_history.py. Forecasts
combine recent ordinary windows with earlier campaign ratios and preserve the
campaign codes used for verification. This module has no Streamlit dependency.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
import json
import math
from pathlib import Path
from statistics import median, quantiles
from typing import NotRequired, TypedDict, cast


START_HOURS = (10, 12, 18, 19, 20, 21)
CUTOVER = {date(2025, 7, 12), date(2025, 7, 13)}
WEEK = timedelta(days=7)
MIN_ORDINARY = 3
MAX_ANALOGS = 8


class Metadata(TypedDict):
    dataset: str
    order_snapshot: str
    corrected_eligible_lines: int
    history_start: str
    history_end_exclusive: str
    finance_audit_snapshot: NotRequired[str | None]


class SlotRow(TypedDict):
    category: str
    day: str
    start_hour: int
    orders: int
    revenue_ghs: str
    units: int
    known_on: str


class CampaignRow(TypedDict):
    promo_code: str
    promo_name: str
    category: str
    discount_pct: int
    starts_at_local: str
    ends_at_local: str


class ProductRow(TypedDict):
    product_id: int
    product_name: str
    category: str


class CampaignProductRow(TypedDict):
    campaign_code: str
    product_id: int
    units: int
    discountable_gross_ghs: str
    campaign_discount_ghs: str


class Export(TypedDict):
    version: int
    metadata: Metadata
    slots: list[SlotRow]
    campaigns: list[CampaignRow]
    products: list[ProductRow]
    campaign_products: list[CampaignProductRow]


@dataclass(frozen=True)
class Sales:
    orders: int
    revenue_ghs: float
    units: int
    known_on: date


@dataclass(frozen=True)
class Campaign:
    code: str
    category: str
    discount_pct: int
    start: datetime
    end: datetime

    @property
    def flash(self) -> bool:
        return (
            self.end - self.start == timedelta(hours=2)
            and self.start.hour in START_HOURS
            and self.start.time() == time(self.start.hour)
        )


@dataclass(frozen=True)
class Band:
    low: float
    central: float
    high: float

    @classmethod
    def from_values(cls, values: list[float]) -> "Band":
        """Use the middle 80% of analog scenarios, with interpolation."""
        if len(values) == 1:
            return cls(values[0], values[0], values[0])
        bounds = quantiles(values, n=10, method="inclusive")
        return cls(bounds[0], median(values), bounds[-1])


@dataclass(frozen=True)
class Ordinary:
    orders: float
    revenue_ghs: float
    units: float
    days: tuple[date, ...]


@dataclass(frozen=True)
class Analog:
    campaign: Campaign
    recorded: Sales
    ordinary: Ordinary
    discountable_gross: float
    recorded_discount: float


@dataclass(frozen=True)
class Forecast:
    ordinary: Ordinary
    analogs: tuple[Analog, ...]
    orders: Band
    revenue_ghs: Band
    units: Band


@dataclass(frozen=True)
class StockLine:
    product: str
    units: Band
    campaigns_with_units: int


@dataclass(frozen=True)
class Economics:
    extra_orders: float
    extra_revenue_ghs: float
    cost_ceiling_ghs: float | None
    modeled_change_ghs: float | None
    extra_orders_needed: int | None


class History:
    """Index verified aggregate exports by category, date, and promotion."""

    def __init__(self, payload: Export) -> None:
        if payload["version"] != 1:
            raise ValueError("Unsupported planner export version. Rebuild the aggregate file.")
        self.metadata = payload["metadata"]
        self.start = date.fromisoformat(self.metadata["history_start"])
        self.end = date.fromisoformat(self.metadata["history_end_exclusive"])
        self.names = {row["product_id"]: row["product_name"] for row in payload["products"]}
        self.categories = sorted({row["category"] for row in payload["products"]})
        if not self.categories or self.start >= self.end:
            raise ValueError("Planner export needs categories and a valid history interval.")
        self.slots = {
            (row["category"], date.fromisoformat(row["day"]), row["start_hour"]): Sales(
                row["orders"],
                float(row["revenue_ghs"]),
                row["units"],
                date.fromisoformat(row["known_on"]),
            )
            for row in payload["slots"]
        }
        if len(self.slots) != len(payload["slots"]):
            raise ValueError("Planner export contains duplicate category/date/slot rows.")
        if any(
            category not in self.categories or not self.start <= day < self.end
            or hour not in START_HOURS or sales.orders < 0 or sales.units < 0
            or not math.isfinite(sales.revenue_ghs)
            for (category, day, hour), sales in self.slots.items()
        ):
            raise ValueError("Planner export contains invalid slot measures or dimensions.")
        self.campaigns = [
            Campaign(
                row["promo_code"], row["category"], row["discount_pct"],
                datetime.fromisoformat(row["starts_at_local"]),
                datetime.fromisoformat(row["ends_at_local"]),
            )
            for row in payload["campaigns"]
        ]
        self.product_units: dict[str, dict[int, int]] = {}
        self.prices: dict[str, tuple[float, float]] = {}
        for row in payload["campaign_products"]:
            code = row["campaign_code"]
            product = row["product_id"]
            units = self.product_units.setdefault(code, {})
            if product not in self.names or product in units:
                raise ValueError("Planner export has an unknown or duplicate campaign product.")
            units[product] = row["units"]
            gross, discount = self.prices.get(code, (0.0, 0.0))
            self.prices[code] = (
                gross + float(row["discountable_gross_ghs"]),
                discount + float(row["campaign_discount_ghs"]),
            )

    @classmethod
    def read(cls, path: Path) -> "History":
        """Read the versioned aggregate contract produced by the Spark job."""
        with path.open(encoding="utf-8") as handle:
            return cls(cast(Export, json.load(handle)))

    def sales(self, category: str, day: date, hour: int) -> Sales:
        """A covered slot without recorded activity has zero orders."""
        next_month = (day.replace(day=28) + timedelta(days=4)).replace(day=2)
        result = self.slots.get((category, day, hour), Sales(0, 0.0, 0, next_month))
        # Whole-month delivery completes on the second day of the next month.
        # Late versions and applied Finance requests can delay availability further.
        return Sales(
            result.orders, result.revenue_ghs, result.units, max(next_month, result.known_on)
        )

    def overlaps(self, start: datetime, ignored_code: str = "") -> bool:
        """An overlapping campaign in any category can change store-wide traffic."""
        end = start + timedelta(hours=2)
        return any(
            start < campaign.end and campaign.start < end and campaign.code != ignored_code
            for campaign in self.campaigns
        )

    def ordinary(self, category: str, target: date, hour: int, as_of: date) -> Ordinary | None:
        """Use up to eight recent available matches from the same weekday and slot."""
        days: list[date] = []
        sales: list[Sales] = []
        # Beginning the search before both the planned day and the forecast cutoff
        # avoids including future ordinary windows in longer-lead scenarios.
        for weeks in range(1, 19):
            day = target - weeks * WEEK
            if day >= as_of or day in CUTOVER or not self.start <= day < self.end:
                continue
            if self.overlaps(datetime.combine(day, time(hour))):
                continue
            observed = self.sales(category, day, hour)
            if observed.known_on >= as_of:
                continue
            days.append(day)
            sales.append(observed)
            if len(days) == 8:
                break
        if len(days) < MIN_ORDINARY:
            return None
        return Ordinary(
            median(row.orders for row in sales),
            median(row.revenue_ghs for row in sales),
            median(row.units for row in sales),
            tuple(days),
        )

    def prior_analogs(self, category: str, as_of: date) -> list[Analog]:
        """Build campaign ratios using only ordinary data available at each sale."""
        matches: list[Analog] = []
        for campaign in self.campaigns:
            day = campaign.start.date()
            hour = campaign.start.hour
            if (
                campaign.category != category or not campaign.flash or day >= as_of
                or self.overlaps(campaign.start, campaign.code)
            ):
                continue
            recorded = self.sales(category, day, hour)
            if recorded.known_on >= as_of or recorded.orders == 0:
                continue
            ordinary = self.ordinary(category, day, hour, day)
            if ordinary is None or min(ordinary.orders, ordinary.revenue_ghs, ordinary.units) <= 0:
                continue
            gross, discount = self.prices.get(campaign.code, (0.0, 0.0))
            matches.append(Analog(campaign, recorded, ordinary, gross, discount))
        return matches


def scenario_revenue(match: Analog, discount_pct: int) -> float:
    """Replace the campaign discount on coded lines while holding demand fixed."""
    if discount_pct == match.campaign.discount_pct:
        return match.recorded.revenue_ghs
    return match.recorded.revenue_ghs + match.recorded_discount - (
        match.discountable_gross * discount_pct / 100
    )


def forecast(
    history: History, category: str, target: date, hour: int, discount_pct: int, as_of: date,
) -> Forecast | None:
    """Compare a proposed two-hour slot with recent ordinary sales and earlier campaigns."""
    if (
        as_of > target or category not in history.categories or hour not in START_HOURS
        or not 0 <= discount_pct <= 100
    ):
        return None
    ordinary = history.ordinary(category, target, hour, as_of)
    if ordinary is None or min(ordinary.orders, ordinary.revenue_ghs, ordinary.units) <= 0:
        return None
    # Keep demand analogs identical across discount scenarios. Prefer comparable
    # hours, then weekend/weekday, then recent examples from the same category.
    analogs = sorted(
        history.prior_analogs(category, as_of),
        key=lambda item: (
            abs(item.campaign.start.hour - hour),
            (item.campaign.start.weekday() >= 5) != (target.weekday() >= 5),
            -item.campaign.start.date().toordinal(),
        ),
    )[:MAX_ANALOGS]
    if not analogs:
        return None
    orders: list[float] = []
    revenue: list[float] = []
    units: list[float] = []
    for match in analogs:
        orders.append(ordinary.orders * match.recorded.orders / match.ordinary.orders)
        revenue.append(
            ordinary.revenue_ghs * scenario_revenue(match, discount_pct) / match.ordinary.revenue_ghs
        )
        units.append(ordinary.units * match.recorded.units / match.ordinary.units)
    return Forecast(
        ordinary, tuple(analogs), Band.from_values(orders), Band.from_values(revenue),
        Band.from_values(units),
    )


def stock_shortlist(history: History, prediction: Forecast) -> list[StockLine]:
    """Scale each comparable campaign's recorded product mix to planned demand."""
    products = {
        product
        for analog in prediction.analogs
        for product in history.product_units.get(analog.campaign.code, {})
    }
    shortlist: list[StockLine] = []
    for product in products:
        quantities: list[float] = []
        for item in prediction.analogs:
            # A missing product contributes zero in this campaign. Scale its
            # historical category share by the corresponding scenario's units.
            units = history.product_units.get(item.campaign.code, {}).get(product, 0)
            quantities.append(prediction.ordinary.units * units / item.ordinary.units)
        observations = sum(value > 0 for value in quantities)
        band = Band.from_values(quantities)
        if observations >= 2 and band.central >= 1:
            shortlist.append(StockLine(history.names[product], band, observations))
    return sorted(shortlist, key=lambda row: (-row.units.central, row.product))[:8]


def economics(prediction: Forecast, fixed_cost: float, cost_per_order: float | None) -> Economics:
    """Evaluate the same assumed variable cost in the ordinary and sale scenarios."""
    ordinary = prediction.ordinary
    extra_orders = prediction.orders.central - ordinary.orders
    extra_revenue = prediction.revenue_ghs.central - ordinary.revenue_ghs
    available = extra_revenue - fixed_cost
    ceiling = available / extra_orders if extra_orders > 0 and available >= 0 else None
    change: float | None = None
    needed: int | None = None
    if cost_per_order is not None:
        change = available - extra_orders * cost_per_order
        sale_orders = prediction.orders.central
        sale_contribution = prediction.revenue_ghs.central - sale_orders * cost_per_order
        if sale_orders > 0 and sale_contribution > 0:
            ordinary_contribution = ordinary.revenue_ghs - ordinary.orders * cost_per_order
            required = (ordinary_contribution + fixed_cost) * sale_orders / sale_contribution
            extra_required = required - ordinary.orders
            nearest = round(extra_required)
            # Floating-point arithmetic can put an exact whole-order threshold
            # just above the integer. Round up only when another order is needed.
            if math.isclose(extra_required, nearest, rel_tol=0, abs_tol=1e-9):
                extra_required = nearest
            needed = max(0, math.ceil(extra_required))
    return Economics(extra_orders, extra_revenue, ceiling, change, needed)
