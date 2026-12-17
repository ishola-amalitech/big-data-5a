"""Replay historical flash-sale decisions against pinned aggregate outcomes.

Compare the app's analog forecast with ordinary sales alone and a small
regularized model. Report errors on the same replayable campaigns for all
three methods. Orders and after-discount revenue are evaluated separately.
"""

import argparse
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from statistics import mean

import numpy as np
from numpy.typing import NDArray

from model import Analog, Campaign, History, forecast, scenario_revenue


# Fix the strength before replay to shrink category and time effects in
# small training sets. Leave the shared intercept unpenalized.
RIDGE_PENALTY = 4.0


@dataclass(frozen=True)
class Replay:
    actual_orders: int
    actual_revenue: float
    ordinary_orders: float
    ordinary_revenue: float
    analog_orders: float
    analog_revenue: float
    modeled_orders: float
    modeled_revenue: float
    orders_in_range: bool
    revenue_in_range: bool


def features(category: str, hour: int, weekday: int, categories: list[str]) -> list[float]:
    """Use known campaign attributes and a shared effect across categories."""
    return [
        1.0,
        (hour - 17) / 5,
        float(weekday >= 5),
        *(float(category == name) for name in categories[1:]),
    ]


def ridge_ratios(
    campaign: Campaign, training: list[Analog], categories: list[str],
) -> tuple[float, float] | None:
    """Fit two regularized log ratios using only campaigns available at decision time."""
    if len(training) < 8:
        return None
    design_matrix: NDArray[np.float64] = np.asarray(
        [
            features(
                row.campaign.category,
                row.campaign.start.hour,
                row.campaign.start.weekday(),
                categories,
            )
            for row in training
        ],
        dtype=np.float64,
    )
    training_ratios: NDArray[np.float64] = np.asarray(
        [
            [
                row.recorded.orders / row.ordinary.orders,
                scenario_revenue(row, campaign.discount_pct) / row.ordinary.revenue_ghs,
            ]
            for row in training
        ],
        dtype=np.float64,
    )
    if np.any(training_ratios <= 0):
        return None
    log_ratios = np.log(training_ratios)
    penalty = np.eye(design_matrix.shape[1], dtype=np.float64) * RIDGE_PENALTY
    penalty[0, 0] = 0
    coefficients = np.linalg.solve(
        design_matrix.T @ design_matrix + penalty,
        design_matrix.T @ log_ratios,
    )
    target = campaign.start
    design: NDArray[np.float64] = np.asarray(
        features(campaign.category, target.hour, target.weekday(), categories), dtype=np.float64
    )
    result = np.exp(design @ coefficients)
    return float(result[0]), float(result[1])


def main() -> None:
    """Print eligible campaign counts, comparable point errors, and band coverage."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("--since", type=date.fromisoformat, default=date(2026, 7, 1))
    args = parser.parse_args()
    history = History.read(args.data)
    rows: list[Replay] = []
    skipped: list[str] = []
    for campaign in history.campaigns:
        day = campaign.start.date()
        if day < args.since or not campaign.flash:
            continue
        target = campaign.start
        estimate = forecast(history, campaign.category, day, target.hour, campaign.discount_pct, day)
        training = [
            analog
            for category in history.categories
            for analog in history.prior_analogs(category, day)
        ]
        ratios = ridge_ratios(campaign, training, history.categories)
        if estimate is None or ratios is None or history.overlaps(target, campaign.code):
            skipped.append(campaign.code)
            continue
        actual = history.sales(campaign.category, day, target.hour)
        rows.append(Replay(
            actual.orders,
            actual.revenue_ghs,
            estimate.ordinary.orders,
            estimate.ordinary.revenue_ghs,
            estimate.orders.central,
            estimate.revenue_ghs.central,
            estimate.ordinary.orders * ratios[0],
            estimate.ordinary.revenue_ghs * ratios[1],
            estimate.orders.low <= actual.orders <= estimate.orders.high,
            estimate.revenue_ghs.low <= actual.revenue_ghs <= estimate.revenue_ghs.high,
        ))
    print(f"{history.metadata['dataset']} · Iceberg snapshot {history.metadata['order_snapshot']}")
    print(f"From {args.since} · {len(rows)} replayed, {len(skipped)} excluded: {', '.join(skipped) or 'none'}")
    if not rows:
        raise SystemExit("No campaigns qualify for a paired replay.")
    print(
        "Ordinary-only MAE — "
        f"orders {mean(abs(row.ordinary_orders - row.actual_orders) for row in rows):,.2f}, "
        f"revenue GHS {mean(abs(row.ordinary_revenue - row.actual_revenue) for row in rows):,.2f}"
    )
    print(
        "Campaign analogs MAE — "
        f"orders {mean(abs(row.analog_orders - row.actual_orders) for row in rows):,.2f}, "
        f"revenue GHS {mean(abs(row.analog_revenue - row.actual_revenue) for row in rows):,.2f}"
    )
    print(
        "Regularized model MAE — "
        f"orders {mean(abs(row.modeled_orders - row.actual_orders) for row in rows):,.2f}, "
        f"revenue GHS {mean(abs(row.modeled_revenue - row.actual_revenue) for row in rows):,.2f}"
    )
    print(
        f"Analog range coverage — orders {sum(row.orders_in_range for row in rows)}/{len(rows)}, "
        f"revenue {sum(row.revenue_in_range for row in rows)}/{len(rows)}"
    )


if __name__ == "__main__":
    main()
