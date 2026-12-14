# Curated history and promotion reporting

## Shopper events

Start with the 2% `cohort_1` export in the development namespace.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/build_shopper_events.py \
  /home/jovyan/data/cohort_1-dev-002 --namespace development
```

The [build job](../work/jobs/build_shopper_events.py) checks every Parquet
schema and compares the original event fields before translating either
storefront's labels or price units. An identical payload with a valid
event ID contributes one shopper event. Conflicting or missing IDs and
invalid values stop the write with row counts by event month and layout.
An anonymous shopper or a search with no product can still be a valid
event.

The job preserves the original price fields and label, a relative delivery
path, and the source layout. It normalizes prices to decimal Ghana cedis
and interprets legacy timestamps using Ghana time (UTC+00). A late file
still contributes to the month when the event actually happened. The
Iceberg table is partitioned by event month, and the job checks the
committed snapshot against the reconciled counts.

### Development reconciliation

| Outcome | Rows |
| --- | ---: |
| Raw clickstream | 2,165,073 |
| Exact extra copies | 8,242 |
| Missing IDs, conflicting IDs, or invalid events | 0 |
| Rows in the development table | 2,156,831 |

The copies all belong to February 2026 by event time. The initial run,
`local-1797258841035`, committed development snapshot
`1018026464386534143`. Its post-write check used a snapshot read option
that Spark rejected. The job now reads the committed snapshot with
Spark SQL's `VERSION AS OF`. The rerun, `local-1797259095876`, committed
snapshot `3290218636762120731` and verified the counts for all 26
layout and event-month groups against the published snapshot.

## Promotion comparison design

**Working baseline\*** · Compare a Wednesday Fashion sale from 21:00
to 23:00 with Fashion performance during those same hours on the
previous Wednesday, provided no scheduled promotion overlaps that
window. If it overlaps a promotion, treat this comparison as unavailable.

\* **Provisional, pending investigation.** A single Wednesday can be
unusually busy or quiet even without a promotion. We will investigate a
more statistically robust baseline later, including whether several
comparable ordinary Wednesdays give a more stable estimate.

Compare the results at their natural level. An order counts once per
window even when it contains several eligible lines. Revenue is summed
across the eligible lines as quantity × unit price − discount.
