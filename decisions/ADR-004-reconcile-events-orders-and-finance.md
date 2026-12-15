# ADR-004: Reconcile events, order lines, and corrections before publishing

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data platform lead

## Context

Clickstream resends can repeat an event, order exports can contain
several versions of a line, and a clock error can put a purchase in
the wrong window. Finance supplies replacement discounts for
specified lines. Each source needs its own identity and audit
rules to keep repeated deliveries and retries from changing revenue.

## Decision

Keep one valid event when all original payload fields agree, keep
the newest version per order ID and line number, and correct the
order clock before assigning a reporting window. Apply each verified
Finance discount as a replacement, retain its reason and audit
snapshots, and stop publication on ambiguous events, conflicting
latest lines, or an unsupported layout.

## Alternatives considered

### Alternative A: Keep the first record for each repeated event ID

- **How it would work:** Choose one record per event ID without
  comparing the original payload fields.
- **Why it is attractive:** It is a simple way to collapse resends.
- **Why rejected:** It can select an arbitrary record when an ID has
  conflicting payloads, including across storefront versions.

### Alternative B: Count every order export as a sale line

- **How it would work:** Include every delivered order record in
  the reporting joins.
- **Why it is attractive:** It keeps the raw version history visible
  and avoids resolving changes in status.
- **Why rejected:** It counts older line versions as additional
  sales, including rows superseded by cancellations.

### Alternative C: Apply blanket discounts or add Finance amounts on retry

- **How it would work:** Treat zero discounts as missing or add the
  supplied amount to the amount already recorded.
- **Why it is attractive:** Either rule is simpler than matching each
  verified correction to its specific line.
- **Why rejected:** Valid full-price rows can have zero discounts.
  Adding amounts can count a correction again when the job retries.

## Consequences

- **What this buys:** At full scale, 107,923,388 event rows reconciled
  to 107,493,893 kept and 429,495 exact copies. The 5,310,290 raw order
  lines reconciled to 5,089,479 latest lines and 220,811 older versions.
  The clock correction moved 1,100 lines to a different month and
  changed order counts or revenue in 43 of 74 promotions. [Reconciliation](../docs/02_data_findings.md#full-export-inventory)
- **What this costs:** The pipeline checks timestamps, versions,
  exact payloads, and Finance requests before it publishes.
  Five no-match Finance requests stay in the audit for follow-up.
- **What it costs the client if I am wrong:** A bad rule can assign
  orders to the wrong sale or misstate revenue. Investigating and
  reprocessing the affected months would delay reliable reporting.
- **What would make me revisit this:** Pause publication and use the
  previous verified snapshots if any governed conflict or invalid
  row remains unresolved or a period fails to balance. Revisit the
  clock rule when a new source has a different purchase-to-order
  timing pattern. [Recovery runbook](../runbooks/recovery.md)

## What this survives

The full Finance run reconciled 1,891 records to 1,884 applied
requests, two extra copies, and five no-match requests. A retry
applied zero updates. Of the applied requests, 1,768 fell within
the March Fashion sale's inclusion rules. They lowered after-discount
revenue by GHS 337,039.56 and preserved the order count.
[Finance evidence](../docs/04_iceberg_evolution.md#full-cohort-evidence)
