# ADR-005: Keep the prior-week promotion comparison provisional

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Analytics engineering lead

## Context

Nana needs a consistent comparison for historical promotions. The
export supplies observed sales and a promotion calendar. It does not
contain a controlled comparison for attributing revenue or profit
to a promotion. Demand, inventory, and other activity can vary
between otherwise similar dates.

## Decision

Use the same Ghana local hours, duration, weekday, and eligible
category one week earlier as a provisional comparison, excluding
windows outside history, during the storefront cutover, or
overlapping an eligible promotion. Show the absolute difference
for a valid zero baseline and leave the percentage blank.

## Alternatives considered

### Alternative A: Use a multiweek ordinary-day median in the historical report

- **How it would work:** Select earlier comparable ordinary windows
  and take the median, using eligibility and availability checks.
- **Why it is attractive:** It is less sensitive to one unusually
  busy or quiet week. The planner uses this method for forecasting.
- **Why rejected:** For this historical report, it would require a
  separate choice and verification of the lookback period, minimum
  sample, and window exclusions. It would still be observational.
  [Planner evidence](../docs/05_flash_sale_planner.md#verification-and-limits)

### Alternative B: Use a controlled pilot as the comparison

- **How it would work:** Use matched groups or randomized exposure for
  a new sale, with tracked costs and comparable inventory.
- **Why it is attractive:** It can support a stronger claim about
  incremental orders and contribution.
- **Why rejected:** The completed historical promotions cannot be
  rerun under those controls. Use a pilot for new budget decisions.

## Consequences

- **What this buys:** A consistent comparison for shortlisting
  campaigns and a clear reason when a comparison is unavailable.
- **What this costs:** Each estimate depends on one earlier date.
  The historical result needs stronger comparison and cost evidence
  before it can support a budget increase.
- **What it costs the client if I am wrong:** A misleading comparison
  can direct spending to promotions that shift demand or reduce
  contribution after expenses.
- **What would make me revisit this:** Test a multiweek comparison
  when the recommendation rests on one date or plausible comparison
  dates change campaign rankings. If the comparison is unavailable,
  report the observed sale figures and flag the missing basis for lift.

## What this survives

The full cohort had eligible comparisons for 71 of 74 promotions.
The March Fashion sale recorded GHS 2,394,819.13 after corrections,
versus GHS 111,616.26 in the prior-week slot, an observed difference
of GHS 2,283,202.87. The rule excluded the Black Friday 2025 candidate
because another sale overlapped it. [Verified promotion results](../docs/03_curated_history.md#corrected-promotion-results-for-the-budget-review)
