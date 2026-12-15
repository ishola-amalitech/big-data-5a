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

## Order lines

Build the shopper-events table first, using the same source export and
namespace. The order job pins the committed shopper-events snapshot it
uses as timestamp and customer evidence.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/build_order_lines.py \
  /home/jovyan/data/cohort_1-dev-002 --namespace development
```

The [order-line job](../work/jobs/build_order_lines.py) keeps one row per
`(order_id, line_no)`, selecting the newest version by export time.
It accounts for older versions and exact extra copies by the recorded
order month. Ambiguous latest versions or missing export timestamps stop
the write. For example, a line first marked pending and later marked
cancelled is kept with its final status.

The job uses the last storefront purchase event for each order, which
lets several lines share the same lookup without multiplying rows. It
validates the link by checking that the customer numbers agree. A normal
order follows the purchase event by 5–59 seconds. An app order with a
gap of 3,605–3,659 seconds is moved back one hour. A missing purchase
clock, a conflicting customer, or a gap outside these rules stops the
write for review.

The table keeps the original order time beside the corrected time and
stores the adjustment in seconds. It retains all supported statuses and
the recorded decimal prices and discounts, including full-price lines
and free gifts. Finance's replacement discounts are applied in a later
milestone. Iceberg partitions the output by corrected order month, and
the job verifies counts, unique line keys within each month, line
amounts, and the number of corrected timestamps from the new snapshot.

### Development reconciliation

| Outcome | Rows |
| --- | ---: |
| Raw order lines | 106,023 |
| Superseded versions | 4,296 |
| Exact extra copies or rows needing version review | 0 |
| Published latest lines | 101,727 |
| Published lines adjusted by one hour | 25,469 |
| Adjusted lines that changed day | 767 |
| Adjusted lines that changed month | 23 |

Spark application `local-1797265221426` used shopper-events snapshot
`3290218636762120731` and committed order-lines snapshot
`4453205700751049957`. The verification matched all 24 corrected
months. The build found no unmatched purchase clocks, customer
mismatches, or invalid catalogue, status, or money values.

An independent SQL read of the same snapshot
(`local-1797265307557`) confirmed 101,727 globally unique line keys and
verified that 223 free-gift lines, 5,557 cancelled lines, and 3,209
returned lines were preserved.

## Promotion performance

Build the report after shopper events and order lines. The
[report job](../work/jobs/build_promotion_report.py) reads the promotion
calendar and pins both curated input snapshots. It saves one row per
promotion with those input snapshot IDs.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/build_promotion_report.py \
  /home/jovyan/data/cohort_1-dev-002 --namespace development
```

Both windows use Ghana local time with an inclusive start and exclusive
end. Category promotions count activity for that category. Storewide
promotions include all categories. Count view, cart-add, and
purchase events from the shopper table. Count distinct order IDs and
sum eligible order-line revenue from the order table. Revenue per line
is quantity × unit price − recorded discount. The first report uses
Adwoa's rule of excluding cancelled lines and including pending,
delivered, and returned lines. Finance adjustments come in Milestone 4.

**Working baseline\*** · Compare a Wednesday Fashion sale from 21:00
to 23:00 with Fashion performance during those same hours on the
previous Wednesday, provided no scheduled promotion overlaps that
window. The report applies the same prior-week rule to every promotion.
It marks a comparison unavailable when it falls outside the history,
overlaps a scheduled sale, or intersects the storefront cutover
weekend on 2025-07-12 and 2025-07-13.

\* **Provisional, pending investigation.** A single Wednesday can be
unusually busy or quiet even without a promotion. We will investigate a
more statistically robust baseline later, including whether several
comparable ordinary Wednesdays give a more stable estimate.

For each measure, the difference is promotion value minus baseline
value. Percentage lift is 100 × difference ÷ baseline value. A valid
window with no matching activity has a zero value. An unavailable
baseline leaves its measures and lift null. With a zero baseline value,
the difference remains available and percentage lift is null.

### Development verification

The 2% `cohort_1` report used shopper-events snapshot
`3290218636762120731` and order-lines snapshot `4453205700751049957`.
Spark application `local-1797319071420` verified all 74 published
rows in snapshot `8697844873730170223`. Seventy-one promotions had
available baselines, one was outside the history, and two overlapped
other scheduled promotions.

Independent Spark SQL checks in application `local-1797319199356`
matched all five measures for Black Friday 2025 and the March Fashion
sale, including the Fashion baseline. The checks also covered category
matching, start and end boundaries, overlap, data coverage, and zero
baselines.

| Promotion and window | Views | Cart adds | Purchases | Orders | Revenue (GHS) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Black Friday 2025, sale | 5,817 | 806 | 376 | 188 | 294,696.38 |
| March Fashion `FS2603A`, sale | 1,570 | 194 | 80 | 44 | 22,617.80 |
| March Fashion `FS2603A`, prior week | 96 | 11 | 9 | 8 | 2,164.89 |

The Black Friday 2025 comparison overlaps `FS2511C` and has no lift
value. March Fashion revenue is GHS 20,452.91 above the provisional
comparison, or 944.7552% (100 × 20,452.91 ÷ 2,164.89).

For example, reproduce the sale's order count and revenue directly
from the development order-lines snapshot.

```sql
SELECT COUNT(DISTINCT order_id) AS orders,
       SUM(quantity * unit_price_ghs - discount_ghs) AS revenue_ghs
FROM lake.development.order_lines VERSION AS OF 4453205700751049957
WHERE order_ts >= TIMESTAMP '2026-03-17 18:00:00Z'
  AND order_ts < TIMESTAMP '2026-03-17 20:00:00Z'
  AND category = 'Fashion'
  AND status <> 'cancelled';
```

## Full cohort rebuild

With Spark running and the full `cohort_1` export already generated,
run the jobs in order. They publish to `lake.curated` and keep each
table's previous Iceberg snapshots on a retry. If a job stops, check its
exit status and any printed snapshot ID. After resolving the error,
resume with that job if its upstream snapshots already passed their
checks for the same export.

```bash
(
  set -e
  for job in shopper_events order_lines promotion_report; do
    docker compose exec -T spark spark-submit \
      "/home/jovyan/work/jobs/build_$job.py" \
      /home/jovyan/data/history --namespace curated
  done
)
```

### First full-cohort run

The run used the existing 1.0-scale `cohort_1` export, Spark 4.1.2,
and Iceberg 1.11.0 in the lab container with 4 CPUs, 6 GiB of memory,
and no swap. Elapsed time starts with the generated files already in
place.

The shopper-events job reconciled 107,923,388 raw rows to 107,493,893
retained events and 429,495 exact extra copies across 27 layout and
event-month groups. No rows needed review. Spark application
`local-1797319225800` verified snapshot `938469440363607621` in
1,538 wall-clock seconds (25 min 38 s).

The event log recorded 28.47 GB of shuffle reads and 4.90 GB of disk
spill across successful tasks. Stage 16 took 558.9 s across 200 tasks.
Stage 9 had a 0.526 s median task and a 46.717 s longest task, with
2.86 GB spilled to disk in that stage. These timings identify places
to inspect during tuning.

The order-line job reconciled 5,310,290 raw rows to 5,089,479 latest
lines and 220,811 superseded versions across 24 months. It shifted
1,274,179 app timestamps back an hour, including 1,100 lines whose
corrected month changed. Spark application `local-1797320760921`
verified order-lines snapshot `8570425457149446590` in 192 seconds.

Spark application `local-1797320953648` used those two inputs and
verified all 74 promotions in `lake.curated.promotion_performance`
snapshot `3872886016782287889` in 63 seconds. The full rebuild took
1,793 seconds (29 min 53 s), exceeding the 20-minute target by
9 min 53 s. The Spark container high-water mark reached 6.00 GiB,
including file cache, with zero out-of-memory kills. The order and
promotion applications recorded 1.55 GB and 5.07 MB of shuffle reads,
respectively, with zero disk spill in both.

Independent SQL in Spark application `local-1797321107592` matched the
full report against the pinned event and order-line snapshots.

| Promotion and window | Views | Cart adds | Purchases | Orders | Revenue (GHS) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Black Friday 2025, sale | 285,751 | 39,024 | 18,216 | 9,458 | 18,389,318.40 |
| March Fashion `FS2603A`, sale | 77,558 | 10,570 | 5,129 | 2,753 | 2,731,858.69 |
| March Fashion `FS2603A`, prior week | 4,903 | 673 | 304 | 237 | 111,616.26 |

The March Fashion sale was GHS 2,620,242.43 above the provisional
comparison, or 2,347.5454% (100 × 2,620,242.43 ÷ 111,616.26), using the
recorded discounts. Black Friday's comparison was unavailable due to
the overlapping appliance sale. A development retry committed
snapshot `7221828912633027874`. The independent check read both that
snapshot and `8697844873730170223` and found all 74 rows identical.

## Corrected promotion results for the budget review

On 2026-12-15, the final review read full `cohort_1` promotion
snapshot `2128188875173311230`, confirmed as main. The prior-week
candidate uses the same category and local hours. Each valid
comparison is weighted once per calendar promotion. Each revenue
total uses quantity × unit price minus discounts, excludes
cancelled lines, and includes eligible pending and returned lines.

| Prior-week comparison | Calendar promotions | Higher revenue | Equal revenue | Lower revenue |
| --- | ---: | ---: | ---: | ---: |
| Available | 71 | 71 | 0 | 0 |
| Outside available history | 1 | — | — | — |
| Overlapping promotion | 2 | — | — | — |
| Total | 74 | | | |

| Campaign | Sale orders | Prior-week orders | Sale revenue (GHS) | Prior-week revenue (GHS) | Difference (GHS) |
| --- | ---: | ---: | ---: | ---: | ---: |
| March Fashion `FS2603A` | 2,753 | 237 | 2,394,819.13 | 111,616.26 | 2,283,202.87 |
| Black Friday 2024 | 7,193 | 2,781 | 14,627,916.84 | 5,875,104.13 | 8,752,812.71 |
| Black Friday 2025 | 9,458 | — | 18,389,318.40 | — | — |

The March Fashion difference is `2,394,819.13 − 111,616.26` in GHS.
The Finance decrease was `2,731,858.69 − 2,394,819.13 = 337,039.56`
in GHS, or 12.34% of the pre-correction sale revenue.
These results describe generated history under a one-week comparison.
Use the [comparison decision](../decisions/ADR-005-promotion-comparison-window.md)
for the conditions under which this evidence supports budget review.

```sql
SELECT baseline_status, count(*) AS campaigns,
       count_if(revenue_ghs_delta > 0) AS above,
       count_if(revenue_ghs_delta = 0) AS tied,
       count_if(revenue_ghs_delta < 0) AS below
FROM lake.curated.promotion_performance VERSION AS OF 2128188875173311230
GROUP BY baseline_status
ORDER BY baseline_status;
```
