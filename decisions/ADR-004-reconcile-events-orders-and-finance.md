# ADR 004 · Reconcile at source grain before publishing revenue

| Field | Value |
| --- | --- |
| Status | Accepted for the lab |
| Date | 2026-12-15 |
| Decision owner | Data platform lead |

Keep one shopper event per valid event ID when every original
payload field agrees. Keep the latest export per order line, using
the order ID and line number together. Stop publication on
ambiguous events, conflicting latest lines, or an unsupported
source layout. Resolve the order clock before assigning a line to
a month or a promotion. Apply each verified Finance replacement
to the matched line once, retain its reason, and record before and
after snapshots with an audit of all requests.

## Evidence

At scale 1.0, 107,923,388 event rows reconciled to 107,493,893 kept
and 429,495 exact copies. The original labels and prices were part
of the equality check. The 5,310,290 raw order lines reconciled to
5,089,479 latest lines and 220,811 older versions. The clock
repair changed the month of 1,100 lines and affected order counts
or revenue in 43 of 74 promotions. [Reconciliation](../docs/02_data_findings.md#full-export-inventory)

Finance sent 1,891 records. The pipeline applied 1,884 distinct
requests, accounted for two extra copies, and recorded five no-match
requests. Processing the same input again applied zero updates.
For the Fashion sale `FS2603A`, 1,768 applied lines met the sale's
inclusion rules. The correction reduced its after-discount revenue
by GHS 337,039.56 without changing its order count.
[Finance evidence](../docs/04_iceberg_evolution.md#full-cohort-evidence)

## Alternatives and fallback

Dropping every repeated event ID is simpler. It can select a version
arbitrarily when payloads disagree. Counting all order exports keeps
the raw history visible, and it counts older versions and statuses as
if they were new sales. Blanket replacement of zero discounts would
treat valid full-price rows as errors. Applying Finance amounts as
increments would change revenue on a retry.

Require zero unresolved conflicting or invalid rows governed by the
write checks and an exact reconciliation by the relevant period. If
an input breaches either condition, pause publication and investigate
using the previous verified snapshots. Resolve missing Finance lines
with Finance and keep them visible in the audit. Review the clock
rule before accepting a source with a different purchase-to-order
time pattern. A wrong rule can misstate campaign revenue, and the
rollback or reprocessing cost grows with the affected period.
[Recovery runbook](../runbooks/recovery.md)
