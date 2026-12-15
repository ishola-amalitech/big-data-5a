# Data findings

## Assigned cohort `cohort_1`

The instructor-assigned seed is `cohort_1`. The assigned-cohort checks ran
on 2026-12-14 in the pinned Spark container using `cohort_1-dev-002`
at scale 0.02 and the full export at scale 1.0.

### Source readers

| Source | What the reader checks and preserves |
| --- | --- |
| [Clickstream](../work/jobs/read_clickstream.py) | Checks the Parquet footers against two supported schemas. The legacy export stores prices in cedis and timestamps without a zone. The newer platform stores prices in integer pesewas and UTC timestamps, and adds an app version. |
| [Order lines](../work/jobs/read_orders.py) | Checks both order layouts and preserves their original customer IDs. The legacy export uses integers and the platform uses text with a prefix and leading zeros. The pair `(order_id, line_no)` identifies a line across exports. |
| [Products, promotions, and Finance corrections](../work/jobs/read_reference.py) | Checks the product Parquet schema, CSV headers and field counts, and the declared column types. Validates product and promotion keys and promotion windows before joins. |

Spark reads using the declared schema once a layout is recognized. An
unsupported layout stops the reader with details of the mismatch. The
[curated build](03_curated_history.md#shopper-events) converts the two
price units to exact decimal cedis and preserves the original values for audit.

On `cohort_1-dev-002`, both Spark readers matched the raw row counts
from the Parquet footers.

| Source and layout | Files | Raw rows |
| --- | ---: | ---: |
| Legacy clickstream | 10 | 713,521 |
| Platform clickstream | 9,188 | 1,451,552 |
| Legacy order lines | 9 | 31,961 |
| Platform order lines | 16 | 74,062 |

The reader runs are recorded as Spark applications
`local-1797255867961` for clickstream and `local-1797256107546` for orders.

### Development findings

The clickstream check compares all original event fields before
normalizing labels. For a valid ID, it keeps one copy of an identical event and
reports missing IDs or conflicting details for review. The order check
keeps the latest export timestamp per order line and flags conflicting
latest versions. Both reconcile the raw and retained counts by the
month the action occurred.

Of 2,165,073 raw clickstream rows, 2,156,831 are retained by the
proposed exact-copy rule. The resend accounts for all 8,242 extra rows,
and every copy matched an original. None of the extra rows qualified
for the assigned sample's promotion-window view, cart-add, or purchase
counts.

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
returned lines. Applying the corrections confirmed these figures in
the [published Iceberg report](04_iceberg_evolution.md#full-cohort-evidence).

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

### Reconciliation and decision risk

The full export reconciles as follows. Each row in a source is
accounted for at that source's grain.

| Source | Received | Retained or applied | Other outcomes |
| --- | ---: | ---: | --- |
| Shopper events | 107,923,388 | 107,493,893 | 429,495 exact copies |
| Order lines | 5,310,290 | 5,089,479 | 220,811 superseded versions |
| Products | 1,200 | 1,200 | Every catalogue key verified |
| Promotions | 74 | 74 | One result per calendar code |
| Finance requests | 1,891 | 1,884 | Two extra copies and five no-match requests |

The following priority uses the size or reach of the distortion in
the observed checks. The individual experiments isolate different
effects. Their differences cannot be added together.

1. **Repeated order versions.** Including older versions inflated
   Black Friday 2025's revenue by GHS 18,861,421.70 in the isolated
   recorded-clock check (GHS 37,039,292.46 minus GHS 18,177,870.76).
2. **Order clock and late delivery.** The one-hour order correction
   changed the orders or revenue in 43 of 74 promotion windows.
   Delivery dates can also move activity into the wrong reporting
   month if used in place of event timestamps.
3. **Storefront label change.** Reading legacy labels alone would miss
   every recorded Black Friday 2025 view and cart add found in the
   quality check, distorting the engagement Nana sees.
4. **Missing recorded discounts.** Finance reduced March Fashion
   revenue by GHS 337,039.56 after the clock and cancellation checks.
   Preserve legitimate zero discounts and full-price orders. Apply
   only matching, validated replacements.
5. **Exact clickstream copies.** Copies inflated the underlying
   history by 429,495 rows. Their removal affected none of the
   promotion-window views, cart adds or purchases under the
   assigned cohort's rules.

### Reproduce the assigned-cohort checks

To inspect the source layouts on the 2% export, run from the project root.
Add `--sample` to validate all file schemas and read one file per layout.

```bash
(
  set -e
  export_dir=/home/jovyan/data/cohort_1-dev-002
  for source in clickstream orders; do
    docker compose exec -T spark spark-submit \
      "/home/jovyan/work/jobs/read_$source.py" "$export_dir/$source"
  done
)
```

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
