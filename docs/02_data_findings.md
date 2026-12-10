# Data findings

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
recorded as Spark application `local-1796912179656`. Verification on
the full cohort export is pending.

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

| Export era | Example path under `orders/` | Customer ID in sample | Files | Raw rows |
| --- | --- | --- | ---: | ---: |
| Legacy | `export_date=2024-11-02/part-00000.parquet` | `189279` as an integer | 9 | 31,232 |
| New platform | `export_date=2025-08-02/part-00000.parquet` | `C0168508` as text | 16 | 74,186 |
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
Verification on the full cohort export is pending.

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

Verification on the full cohort export is pending.
