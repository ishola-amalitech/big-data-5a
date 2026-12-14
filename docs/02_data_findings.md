# Data findings

## Assigned cohort `cohort_1`

The instructor-assigned seed is `cohort_1`. The assigned-cohort checks ran
on 2026-12-14 in the pinned Spark container using `cohort_1-dev-002`
at scale 0.02 and the full export at scale 1.0. The original
`lab5a-dev` results below document the provisional run.

Of 2,165,073 raw clickstream rows, 2,156,831 are retained by the
proposed exact-copy rule. The resend accounts for all 8,242 extra rows,
and every copy matched an original. None of the extra rows qualified
for the assigned sample's promotion-window view, cart-add, or purchase
counts. The earlier provisional sample had a different result.

Spark verified 1,200 catalogue rows, 74 promotion calendar rows, and
35 Finance records. From 106,023 raw order rows, 101,727 were the most
recent version of their line and 4,296 were superseded. Of the repeated
lines, 563 changed status. There were no conflicting latest versions or
exact extra copies. Selecting the latest version changed the figures for
four promotion windows. For Black Friday 2025 the reported orders
fell from 199 to 186 and reported net revenue from GHS 614,915.78 to
GHS 301,232.20.

The latest order lines included 95,300 full-price lines without a promo
code, 223 free gifts, 6,176 lines with a positive recorded discount,
and 28 zero-discount app lines with a matching Finance request.
The 35 Finance records account for 28 candidate replacements, two
extra copies, and five requests without a matching order line.
Using the recorded order clock puts eight candidate replacements
inside `FS2603A`, for an estimated GHS 647.00 reduction before the
clock adjustment is considered.

The clock investigation identified 25,469 app order lines one hour
ahead, including 23 lines that move to a different month after
adjustment. Adjusting the clock changed orders or revenue in 43 of
74 promotion windows. All 28 Finance candidates align with the
`FS2603A` window after adjustment. Five are cancelled and excluded
by Adwoa's existing rule. The remaining 23 reduce estimated window
revenue from GHS 22,617.80 to GHS 20,739.30, a GHS 1,878.50 difference.

Among regularly delivered events, 7,033 arrived in a later month.
The old event labels would miss 5,817 views and 806 cart adds on Black
Friday 2025. The catalogue and calendar checks found no orphan product
references or overlapping windows. The Spark applications for the
order versions, discounts, clickstream duplicates and export quality
checks were `local-1797247954814`, `local-1797248025258`,
`local-1797248103483` and `local-1797248304013`, respectively.

### Full export inventory

The standard generator completed on `cohort_1` at scale 1.0 and wrote
to `/home/jovyan/data/history`. The clickstream row count includes
resent deliveries.

| Source | Files | Raw rows |
| --- | ---: | ---: |
| Clickstream | 9,229 | 107,923,388 |
| Order lines | 25 | 5,310,290 |
| Products | 1 | 1,200 |
| Promotions | 1 | 74 |
| Finance corrections | 1 | 1,891 |
| Total | 9,257 | 113,236,843 |

The full order version check retained 5,089,479 lines and accounted
for the other 220,811 rows as superseded versions. Of those repeated
keys, 31,012 changed status. No lines needed version review. This
changed four promotion windows under the recorded order clock. For
Black Friday 2025 the order count fell from 9,824 to 9,352 and revenue
after discounts fell from GHS 37,039,292.46 to GHS 18,177,870.76
in this isolated version comparison. Spark application
`local-1797248570167` recorded the reconciliation by month.

The full Finance check reconciled 1,891 records to 1,884 candidate
replacements, two extra exact copies and five unmatched requests.
Among the latest order lines, 4,764,182 were full-price, 10,773 were
free gifts and 312,640 had a positive discount already recorded. The
1,884 candidates had a zero discount recorded. Under the recorded
clock and cancellation rule, 837 would reduce `FS2603A` revenue by
GHS 198,483.76. Spark application `local-1797248694071` recorded
this estimate before the clock adjustment.

The full clickstream reconciliation found **429,495 exact extra
copies**, all with originals in regular files. That leaves
107,493,893 events under the exact-copy rule, with no conflicting or
missing IDs. As in the assigned development sample, none of the
resend copies entered the reported promotion-window views, cart adds
or purchases. Spark application `local-1797248815719` recorded the
counts by event month and event type.

The full clock check linked every latest order line to a storefront
purchase. It found **1,274,179 app order lines** one hour ahead.
Adjusting their timestamps moved 34,420 lines to a different day,
including 1,100 to a different month. The adjustment changed orders
or revenue in 43 of 74 promotion windows.

For `FS2603A`, the adjusted clock and existing cancellation rule
bring 1,768 Finance candidates into the revenue calculation. The
discount estimate reduces window revenue from **GHS 2,731,858.69**
to **GHS 2,394,819.13**. The reduction is GHS 337,039.56,
or 12.34% of the pre-correction window revenue (337,039.56 ÷ 2,731,858.69).
The estimate uses quantity × unit price − discount for each line and
excludes cancelled lines. The existing rule still includes pending and
returned lines. Applying the corrections and checking the published
Iceberg figures are separate milestone work.

The full check also found 345,611 events from regular deliveries
that arrived in a later month. Using only the legacy labels on Black
Friday 2025 would miss 285,751 views and 39,024 cart adds. Product
references and calendar windows passed their checks. Of the 9,229
clickstream files, 8,843 were microbatch files. Spark application
`local-1797249652386` completed the full export quality checks.

The submission review also checked every saved month in the full-cohort
reconciliation and independently scanned all 5,310,290 raw order lines
for the stricter sales-input checks. Every month balanced, and the
full export passed those input checks.

All five Spark diagnosis jobs passed after the review on
`cohort_1-dev-002`, with the outcomes matching the reported counts.
The new monthly checks reported zero unbalanced groups. The order
version and export quality review runs are recorded as Spark
applications `local-1797251263560` and `local-1797251517553`.

### Reproduce the assigned-cohort checks

From the project root, use Spark and the generated full export. Set
`export_dir=/home/jovyan/data/cohort_1-dev-002` for the development
recheck. The commands stop at the first failing check. They read the
inputs and print evidence to the terminal and Spark event logs.

```sh
(
  set -e
  export_dir=/home/jovyan/data/history
  for job in read_reference profile_order_line_versions profile_order_discounts \
    profile_clickstream_duplicates profile_export_quality; do
    docker compose exec -T spark spark-submit \
      "/home/jovyan/work/jobs/$job.py" "$export_dir"
  done
)
```

## Provisional seed `lab5a-dev`

The sections below preserve the preliminary findings from the earlier
provisional seed. Use the assigned-cohort section above for submission figures.

## Clickstream file layouts

The first check used the `dev-002` development export at scale `0.02`
with seed `lab5a-dev`. We compared a file from each storefront era,
then checked every clickstream file's Parquet footer. The footer gives
us the column names and types without loading the event rows.

| Export era | Example path under `clickstream/` | Timestamp | Price | Files | Raw rows |
| --- | --- | --- | --- | ---: | ---: |
| Legacy | `year=2024/month=10/part-00000.parquet` | No time zone stored | `price_ghs` as a double | 10 | 698,078 |
| New platform | `ingest_date=2025-07-14/mb-00000.parquet` | UTC | `price_pesewas` as an integer, stored as a 64-bit long | 9,188 | 1,458,605 |
| Total | | | | 9,198 | 2,156,683 |

The new platform also adds `app_version`. We preserve the units and
timestamp types from each source when reading it. Later cleaning rules
will define how to compare the timestamps and convert prices to the
same unit. Treating a pesewa value as cedis would inflate that price
by a factor of 100.

Each Parquet file already stores its schema. The
[clickstream reader](../work/jobs/read_clickstream.py) compares that
stored schema with the two layouts the job supports. Once a file
matches, the reader passes the corresponding types to Spark explicitly.
A test file with `event_ts` changed to text
failed before Spark read any rows, with the file path and observed type
in the error.

Spark read 63,901 legacy rows and 22 platform rows in the two sample
files. In the all-file run it read every declared column, and its row
counts matched the footer totals for both eras. The all-file run is
recorded as Spark application `local-1796912179656`. The assigned-cohort
rerun is recorded above.

To see the columns and a few example rows, run from the project root.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/read_clickstream.py \
  /home/jovyan/data/dev-002/clickstream --sample
```

`--sample` checks every footer and reads one file per era in Spark.
Omit it to read all the files and compare Spark's row counts against
the footer totals. These counts describe what arrived before any
deduplication or exclusions.

## Orders file layouts

The orders export has one row per exported order line. An order can
contain several lines, so the pair `(order_id, line_no)` identifies
the line across exports. We preserve every raw row at this step.

| Export era | Example path under `orders/` | Customer ID format | Files | Raw rows |
| --- | --- | --- | ---: | ---: |
| Legacy | `export_date=2024-11-02/part-00000.parquet` | Integer | 9 | 31,232 |
| New platform | `export_date=2025-08-02/part-00000.parquet` | Text with a `C` prefix and leading zeros | 16 | 74,186 |
| Total | | | 25 | 105,418 |

Only `customer_id` changes type between the two layouts. The
[orders reader](../work/jobs/read_orders.py) preserves the prefix and
leading zeros on platform IDs and keeps prices and discounts as
two-decimal amounts. A later cleaning rule will decide how to match
customer IDs across systems. Matching the raw values directly could
miss a customer when the formats differ.

Spark verified 3,026 legacy rows and 3,803 platform rows in sample mode.
In the all-file run, Spark read every declared column and matched the
footer totals for both eras. Its application ID was
`local-1796914389007`. A disposable file with `customer_id` set to
the floating-point type was rejected before Spark read any rows.
The assigned-cohort rerun is recorded above.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/read_orders.py \
  /home/jovyan/data/dev-002/orders --sample
```

Omit `--sample` to verify every row in the development export.

## Products, promotions, and Finance corrections

Spark read every declared column in these three files from `dev-002`.
The counts match the product Parquet footer and the two CSV record counts.
The Spark application was `local-1796914834498`.

| Source | File | Raw rows | What the reader preserves |
| --- | --- | ---: | --- |
| Product catalogue | `reference/products.parquet` | 1,200 | Product ID, category, price as a two-decimal cedi amount, and launch date |
| Promotion calendar | `reference/promotions.csv` | 74 | Promotion code, category, featured product, discount percentage, and start and end as local clock times |
| Finance corrections | `corrections/finance_corrections.csv` | 37 | Order ID and line number, corrected discount as a two-decimal cedi amount, reason, and date raised |

The [reference readers](../work/jobs/read_reference.py) validate the
product schema from the Parquet footer. The CSV readers check the exact
column names and order, check the number of fields on every record, and
pass declared types and date formats to Spark. The correction count is
the number received. Matching corrections to order lines and deciding
which to apply are separate data checks.

Disposable correction files confirmed that the reader rejects a renamed
column, an extra field on a record, and text in a discount amount.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/read_reference.py \
  /home/jovyan/data/dev-002
```

The assigned-cohort rerun is recorded above.

## Clickstream resends and duplicate event IDs

The [duplicate profile](../work/jobs/profile_clickstream_duplicates.py) uses
the two validated reader schemas. It compares every original field, including
nulls, before translating event labels. Spark tracks whether a row came from
a file named `*-resend.parquet` separately. This lets us check whether a resend
row has a matching copy in a regular file.

For a nonempty ID with identical copies, count the action once and account for
the other rows as extra copies. An ID with differing details or an ID shared
across the two raw layouts goes to review. Missing IDs go to review separately.
The job checks that those outcomes add up to the raw count from the file
footers. It groups the reconciliation by the month the event happened, so
a later arrival does not move an event into another month's figures.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/profile_clickstream_duplicates.py /home/jovyan/data/dev-002
```

For the promotion comparison, map both storefronts' view and cart-add
labels to the same names and use Ghana local time (UTC+00). Match each event
to its product category and to windows that include their start and exclude
their end. Promotions marked `ALL` include every category. Each count is for
a promotion window, so overlapping windows can count an event for more than
one promotion.

### Results on `dev-002`

The 2026-02-16 resend file contained 11,192 extra copies. Every row
matched a regular export row on all event fields. A separate Parquet check
traced the original rows to seven arrival folders from 2026-02-09 through
2026-02-15. The events occurred from 2026-02-09 through 2026-02-12. The full scan found no
other exact copies, conflicting IDs, or missing IDs.

| Scope | Raw rows | Would retain | Extra copies | Rows needing ID review |
| --- | ---: | ---: | ---: | ---: |
| Legacy | 698,078 | 698,078 | 0 | 0 |
| New platform | 1,458,605 | 1,447,413 | 11,192 | 0 |
| Total | 2,156,683 | 2,145,491 | 11,192 | 0 |
| February 2026 only | 100,515 | 89,323 | 11,192 | 0 |

The extra copies comprised 8,362 views, 1,141 cart adds, 526 purchases,
693 searches and 470 wishlists. Only one promotion window was affected
for the three reported event metrics, `FS2602B`, which gained 1,529
extra views, 226 extra cart adds and 104 extra purchase events. A
separate comparison of the resend rows against the product catalogue and
calendar confirmed those counts.

**Severity for the affected promotion is high.** The resend doubled all
three event counts.

| `FS2602B` metric | Raw count | After removing exact copies |
| --- | ---: | ---: |
| Views | 3,058 | 1,529 |
| Cart adds | 452 | 226 |
| Purchase events | 208 | 104 |

This check measures event counts. Order counts, net revenue and
ordinary-day comparisons are separate checks.

Spark application `local-1796915824624` printed the reconciliation for
each event month. This was a read-only diagnosis. The retention counts describe the
proposed cleaning rule. Applying it when publishing the curated tables
is pending. The assigned-cohort verification is recorded above.

## Repeated order-line exports

The [order-line profile](../work/jobs/profile_order_line_versions.py) groups
raw rows by `(order_id, line_no)`. One order can still contain multiple
valid lines. It compares every detail, including status and money, and uses
`exported_at` to order the versions. The purchase month comes from
`order_ts`, so an order update exported in a later month still affects the
original order's figures.

The proposed rule keeps the version with the latest export timestamp. Rows
with all fields identical, including `exported_at`, are exact copies. Earlier
exports are superseded versions even if the business details stayed the same.
If the key is invalid, an export timestamp is missing, or the newest
timestamp has conflicting versions, the job counts the affected rows for
review instead of selecting an arbitrary winner.

On `dev-002`, Spark found **4,436 repeated line keys**, all from orders
placed in November 2025. Of those, 3,722 repeated the same business details
at a later export time and 714 changed status. Quantity, unit price and
discount did not change within these repeated keys. One line changed from
`pending` in the 2025-12-02 export to `cancelled` in the 2026-01-05 export.
Keeping the older version would leave
that line eligible for a sales total even though a later export cancelled it.

| Order period | Raw rows | Would retain | Superseded rows | Exact extra copies | Rows for review |
| --- | ---: | ---: | ---: | ---: | ---: |
| November 2025 | 8,875 | 4,439 | 4,436 | 0 | 0 |
| All months | 105,418 | 100,982 | 4,436 | 0 | 0 |

**Severity is high for the November promotions.** Four promotion windows
changed when counting only the latest versions. This comparison uses
Adwoa's existing rule of excluding cancelled rows, counts each eligible
order once, and calculates line revenue as quantity times unit price
minus discount. The reported differences isolate the choice of order
version before any Finance correction or separate return-handling rule.

| Promotion | Raw orders | Orders after version selection | Raw net revenue (GHS) | Net revenue after version selection (GHS) |
| --- | ---: | ---: | ---: | ---: |
| `FS2511A` | 35 | 35 | 312,525.12 | 156,262.56 |
| `FS2511B` | 42 | 42 | 872,100.26 | 436,050.13 |
| `FS2511C` | 40 | 38 | 30,451.07 | 15,071.05 |
| `BLACKFRI25` | 195 | 184 | 717,584.97 | 351,743.43 |

Spark application `local-1796917976393` verified the totals and printed
the reconciliation by order month. An additional in-memory Spark check
(`local-1796918114484`) verified exact copies, a later cancellation,
conflicting latest versions, missing export times, invalid line numbers
and distinct lines on the same order. This was a read-only diagnosis on the
development export. See the assigned-cohort results above. Applying
the rule in the curated build is pending.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/profile_order_line_versions.py /home/jovyan/data/dev-002
```

## Zero discounts and Finance's correction list

The [discount profile](../work/jobs/profile_order_discounts.py) reuses the
latest-export rule, so the same order line is counted once. It distinguishes
the unit price from the discount. An item can be sold at full price with a
zero discount, or listed at zero price as a free gift with no additional
discount.

| Case on the latest order lines | Rows | Interpretation |
| --- | ---: | --- |
| Zero discount, positive line price, no promo code | 94,701 | Keep as recorded, with no discount. |
| Zero price and zero discount with the `FREEGIFT` code | 201 | Keep the gift line. It contributes GHS 0 in revenue. |
| Zero discount with promo code `FS2603A` | 30 | Finance has a positive replacement amount for each line. |
| Positive discount | 6,050 | Keep the recorded amount unless there is a supported correction. |
| Total latest order lines | 100,982 | Includes cancelled lines so every latest line is accounted for. |

Match Finance requests by `(order_id, line_no)`. Check that the
replacement amount is between zero and the original line's gross value
and that the request has a reason and date. An exact duplicate request
should count once. If different requests target the same key, the
diagnosis leaves the key for review. Report missing order lines without
creating them from the correction list.

| Finance record outcome | Raw records | Distinct requests |
| --- | ---: | ---: |
| Matched candidate | 32 | 30 |
| Order line missing in `dev-002` | 5 | 5 |
| Total | 37 | 35 |

The two extra Finance records are exact copies. All five missing items
carry the customer complaint refund reason. These outcomes describe the
development export. See the assigned-cohort reconciliation above.

### Effect on promotion revenue using the recorded order clock

All 30 matched candidates are app order lines tagged `FS2603A`.
The Finance amounts total GHS 20,311.08 across those lines. Only 10
have an order timestamp inside the promotion's recorded Fashion window
on 2026-03-18 from 21:00 to 23:00 local time. The other 20 are in the
right category but outside the window. A stored promotion code alone
does not put a line in the calendar window.

**Severity is high for this promotion's revenue figure.** Holding
the order selection and cancellation rule fixed, the 10 eligible
replacements reduce revenue after discounts from **GHS 22,866.30 to
GHS 20,142.75**, a reduction of **GHS 2,723.55 (11.9%)**. The existing
report includes returned lines and one of the 10 eligible adjustments
is on a returned line. A separate return policy could change the figures.

Spark application `local-1796919323629` and a separate check against the
source files agreed on the eligible count and the before-and-after
amounts. The clock investigation below rechecks window membership.
Applying Finance corrections with Iceberg audit history comes in a later milestone.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/profile_order_discounts.py /home/jovyan/data/dev-002
```

## The app order clock ran an hour ahead

The [export-quality profile](../work/jobs/profile_export_quality.py) joins
latest order lines to the last storefront purchase event with the same
`order_id`. One record of purchase evidence per order avoids multiplying
order lines when several purchase events share the order ID. The export
was checked in Ghana local time (UTC+00).

All **100,982 latest order lines** had storefront evidence. The normal gap
was 5–59 seconds, with the storefront event first. Another **25,335 app
lines** had a gap of 3,605–3,659 seconds. Web and WhatsApp lines were in
the normal range. Subtracting the extra hour places the affected app orders
from 2025-03-01 through 2026-04-30. **765 lines change date**
after that adjustment, including **24 that change month**.

Apply the one-hour subtraction only to rows supported by the order
clock and channel evidence, keeping the original recorded timestamp
available for audit. Spark application `local-1796919756426` found
that this adjustment changes orders or revenue in **43 of 74 promotion
windows**. For example, `FS2601B` rises from 34 to 41 orders and
from GHS 48,921.22 to GHS 217,703.18 before Finance replacements.

### Revisiting the March Fashion promotion

**Severity is high.** Adjusting the clock brings all 30 matched Finance
lines into `FS2603A`'s calendar window. The earlier result of 10 lines
used the original order clock. The table holds the latest-order and
cancellation rules fixed.

| Scenario | Revenue after discounts (GHS) |
| --- | ---: |
| Recorded order clock and recorded discounts | 22,866.30 |
| Adjusted order clock and recorded discounts | 68,020.97 |
| Adjusted order clock and Finance replacements | 47,709.89 |

This puts the discount impact at **GHS 20,311.08** for the corrected
window. The third row is a read-only estimate before any separate
return-handling rule.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/profile_export_quality.py /home/jovyan/data/dev-002
```

## Storefront conventions, unusual rows, and export layout

- **Event labels.** The baseline counts only `page_view` and
  `cart_add`. The platform uses `view` and `add_to_cart` for the
  same actions. A comparison on the same raw rows shows that the
  legacy-only labels miss all **6,110 views and 784 cart adds** in
  the Black Friday 2025 window. Map both sets of labels in the curated
  event type and preserve the raw label for traceability.
- **Price units and customer IDs.** A separate Parquet scan found no
  negative prices, fractional pesewas in legacy prices, or nonfinite
  legacy prices. Keep unavailable prices null and normalize the two
  price columns to exact decimal cedis, dividing the platform integers by
  100. Comparing customer IDs through matched purchases confirmed the
  numeric portion of both customer ID formats on all 100,982 latest order lines.
  Keep the raw IDs for traceability.
- **Bulk purchases.** All 644 latest order lines with quantities of
  20 or more belong to one customer, represented in both order layouts
  across 226 distinct orders.
  Several orders contain such lines and the maximum quantity is 200 in
  both formats. The repeated pattern supports keeping the lines. Dropping
  or capping the quantities would change order revenue.
- **Anonymous shoppers and searches.** The legacy layout uses a null
  customer ID on 220,390 raw rows. The platform uses zero on 458,234.
  Both are expected anonymous browsing conventions. Keep those events
  and only count known IDs as identified customers. All 135,371 events
  without a product ID or price were searches. Include them in the event
  history.
- **Late arrivals.** Among regular platform arrivals, 185,029 events
  arrived on a later date than they happened. That includes 6,934
  arriving in a later month. Use event time for the promotion window and
  curated event month. Keep file arrival information separately so a
  month rebuild accounts for records delivered later.
- **Reference joins.** Every present clickstream product ID, every latest
  order product ID, and every promotion's featured product matched the
  catalogue. All 74 calendar windows had a start before the end, and
  zero pairs overlapped. The most common product, `11083`, appears on
  274,140 raw events. Preserve the traffic and use the task metrics to
  check whether the concentration causes skew.
- **Tiny files.** 8,832 of 9,198 clickstream Parquet files were early
  platform microbatch files averaging 4,646 bytes, with a range of
  4,194–5,305 bytes. Read the rows under their original file layouts and
  test a compacted layout on curated outputs. The file inventory
  measures the small-file pattern. Its runtime cost and Spark task skew
  are separate benchmark questions.

## Development diagnosis summary

| Priority for the promotion decision | Finding | Main effect to verify in the build |
| --- | --- | --- |
| High | App order clock, legacy-only event labels | Orders fall into the wrong windows and platform traffic is omitted. |
| High | Older order versions, clickstream resend | Older sales states and repeated events inflate revenue or traffic in affected promotions. |
| High for `FS2603A` | Missing app discounts | Revenue after discounts is overstated even after the order clock is aligned. |
| High for month rebuilds | Late file arrivals and clock boundaries | A rebuild keyed solely to file dates loses or misassigns rows. |
| Verify at write time | Price units, customer representations, valid unusual rows and references | Normalize units and preserve legitimate rows and keys. |

| Source | Raw rows | Outcome in the diagnosis |
| --- | ---: | --- |
| Clickstream | 2,156,683 | 2,145,491 events to retain and 11,192 exact extra copies. |
| Order lines | 105,418 | 100,982 latest lines to retain and 4,436 superseded versions. The clock estimate changes timestamps only. |
| Products | 1,200 | Catalogue rows with unique product IDs. |
| Promotions | 74 | Calendar rows with unique promotion codes. |
| Finance | 37 | 30 candidate replacements, 2 exact extra copies and 5 requests with no matching development order line. |
| Total | 2,263,412 | All raw rows accounted for in the development diagnosis. |

The read-only checks used `dev-002` with the development seed.
The assigned full-cohort checks are recorded above. Reconciliation against
the actual curated Iceberg tables, return treatment, and ordinary-day
comparison design belong to the next milestone.
