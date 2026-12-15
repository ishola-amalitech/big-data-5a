# ADR 005 · Keep the prior-week promotion comparison provisional

| Field | Value |
| --- | --- |
| Status | Accepted for the lab |
| Date | 2026-12-15 |
| Decision owner | Analytics engineering lead |

Use the same Ghana local hours, duration, weekday, and eligible category
one week earlier as the historical comparison. Mark it provisional.
Keep the comparison unavailable if its dates fall outside history,
touch the storefront cutover, or overlap an eligible promotion. Keep
absolute differences for valid zero baselines and leave percentage
lift blank when the denominator is zero.

## Evidence

For `FS2603A`, the after-correction sale revenue was GHS 2,394,819.13.
The prior-week slot recorded GHS 111,616.26. Their observed difference
was GHS 2,283,202.87. The comparison aligns the clock and category.
Demand, inventory, and competing activity can still differ across two
dates. Black Friday 2025 had no valid ordinary comparison because its
candidate overlapped another promotion.
[Report rules and timing windows](../docs/03_curated_history.md#promotion-performance)
· [Finance evidence](../docs/04_iceberg_evolution.md#full-cohort-evidence)

## Alternatives and fallback

A multiweek median of comparable ordinary dates reduces dependence
on a single week. The planner uses this approach for forecasts with
availability and overlap checks. It is still a historical comparison.
A controlled pilot with matched groups or randomized campaign exposure
would provide evidence for attributing a change to the promotion.
It requires comparable inventory, tracked exposure, and the costs
needed to estimate contribution.
[Planner evidence](../docs/05_flash_sale_planner.md#verification-and-limits)

Use the existing comparison to shortlist campaigns for review. Revisit
the method before changing the budget when the recommendation depends on
one comparison date, or when plausible comparable dates change the
ranking. If there is no valid comparison, show the recorded campaign
results and flag the missing basis for lift. Acting on a weak baseline
could fund sales that shift demand or lose contribution after expenses.
