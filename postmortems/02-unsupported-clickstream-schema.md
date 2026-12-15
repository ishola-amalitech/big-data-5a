# Unsupported clickstream schema rehearsal

| Field | Value |
| --- | --- |
| Date | 2026-12-15 UTC |
| Environment | `cohort_1` development copy in `lake.recovery_m6a` |
| Incident owner | Data platform operator |

## Impact and detection

The fixture changed `product_id` from an integer to a string in one
of 9,198 raw clickstream deliveries. The Spark reader raised
`Unsupported clickstream schema`, named the affected Parquet delivery,
and displayed its stored types. The repair exited before publishing
anything. The promotion report still pointed to its preceding
verified snapshot, so the changed input had no effect on reported
figures. The fixture preserved the original generated export.

## Timeline

| UTC | Event |
| --- | --- |
| 15:03:26 | Ran the normal March repair against the disposable export containing the changed delivery. |
| 15:03:59 | Repair exited with code 1. Application `local-1797347017326` emitted `MONTH_STARTED` and no `MONTH_COMPLETED`. |
| 15:04:35 | Confirmed unchanged main references for all three history tables and retried against the verified development export. |
| 15:09:26 | Independent recovery check finished and confirmed all three refreshed promotions point to the repaired event and order snapshots. |

## Runbook assessment and contributing factors

The existing contract checks Parquet footers before the event rewrite.
A column name alone would have missed the incompatible type. The
explicit comparison identified the changed delivery while the archived
start record supplied the exact previous snapshots. The runbook now
calls out both the absence of a completion record and the need to
check the current references before deciding whether any output moved.

## Follow-up actions completed

The retry in application `local-1797347091937` matched 99,302 March
shopper events, 4,520 order lines including 28 Finance replacements,
and the results for all three affected promotions. It preserved 24
shopper-event files and 23 order files outside March. Independent
application `local-1797347287273` compared all three tables against
the original verified copy and checked promotion provenance against
the new event and order snapshots. All checks passed. The runbook
includes the observed failure mode and the decision to use a verified
export or an explicitly supported schema on retry.
