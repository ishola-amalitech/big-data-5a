# Iceberg evolution and Finance corrections

## Add the correction reason

Finance identifies corrections by order ID and line number. Store the
reason beside the discount in `order_lines.correction_reason`. The field
is nullable text. A null value means the line has no applied Finance
correction. The schema change runs before any replacement discounts are applied.

Start from the order lines and promotion report built from the same
`cohort_1` inputs. Run the [schema job](../work/jobs/evolve_order_schema.py)
on development first, then use `--namespace curated` for the full cohort.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/evolve_order_schema.py --namespace development
```

The job captures the two current snapshot IDs and the live order file
entries before adding the field. It then checks the new field type,
verifies that the existing lines read with a null reason on the initial
migration, and compares the snapshot IDs and file entries. A retry
recognizes the existing field. An incompatible field or a mismatched
promotion report stops the job with an error.

The raw rebuild can write a null reason when it runs against the evolved
schema. Once applied corrections are present, that raw-only entry point
stops to protect the corrected data. A rebuild that reapplies corrections
belongs to the later steps in this milestone.

## Before-correction evidence

Development Spark application `local-1797323015743` added the field and
verified 24 unchanged order file entries. The March Fashion promotion
`FS2603A` still reports GHS 22,617.80 after recorded discounts.
Retry `local-1797323063677` found the field already present and
verified the same snapshots and files.

Full-cohort application `local-1797323081163` added the field, verified
24 unchanged order file entries, and read the saved March Fashion
revenue of GHS 2,731,858.69. An independent check of Iceberg metadata
versions 1 and 2 confirmed that both migrations preserved the snapshot
history and partition specifications.

| Namespace | Order-lines snapshot | Promotion-report snapshot |
| --- | --- | --- |
| `lake.development` | `4453205700751049957` | `7221828912633027874` |
| `lake.curated` | `8570425457149446590` | `3872886016782287889` |

The snapshot IDs refer to the before-correction data. An added column
changes the schema metadata without advancing either data snapshot.

## Evolve the partition layout

Shopper events now partition new files by event day and product
category. Order lines use corrected order day and product category.
Both use Ghana local time, UTC+00. Day and category match Adwoa's
recent reporting queries. The promotion report keeps its own layout.

Run the [partition migration](../work/jobs/evolve_partition_layout.py)
on development with the mixed-layout check. After it passes, use
`--namespace curated` to evolve the full history. The SQL commands
replace the month transform with day and then add category. If the
second commit is interrupted, a retry can start from the day-only
layout. Once both fields exist, a retry verifies the existing layout.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/evolve_partition_layout.py \
  --namespace development --verify-mixed-layout

docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/evolve_partition_layout.py --namespace curated
```

The change preserves the existing data snapshots and monthly files.
When we add month-scoped processing, the replacement must use explicit
timestamp bounds for the business month so it covers files under both
layouts. [Iceberg 1.11.0 Spark DDL](https://iceberg.apache.org/docs/1.11.0/spark-ddl/)

### Mixed-layout check

The development check wrote two synthetic rows under the month spec,
evolved the table, and appended three rows under the day-and-category
spec. It confirmed the file counts by spec and verified that one query
grouping by day and category reads both sets.

| Day (Ghana local time) | Category | Rows |
| --- | --- | ---: |
| 2026-03-17 | Fashion | 2 |
| 2026-03-17 | Groceries | 2 |
| 2026-03-18 | Fashion | 1 |

The original monthly snapshot still returned its two rows. The job
removed the disposable table after the check.

### Migration evidence

Spark application `local-1797323560422` passed the mixed-layout check
and migrated the development tables. Retry `local-1797323603533`
repeated the check and verified the already-evolved layouts. Full-cohort
application `local-1797323619678` migrated both curated tables.

| Table | Preserved data snapshot | Unchanged live file entries |
| --- | --- | ---: |
| `lake.development.shopper_events` | `3290218636762120731` | 25 |
| `lake.development.order_lines` | `4453205700751049957` | 24 |
| `lake.curated.shopper_events` | `938469440363607621` | 39 |
| `lake.curated.order_lines` | `8570425457149446590` | 24 |

An independent metadata check found the original monthly spec and
unchanged snapshot history in all four tables. Their current specs use
day and category. Both disposable verification tables were purged.

## Apply Finance replacements

Run the [Finance correction job](../work/jobs/apply_finance_corrections.py)
against the matching export after the schema change. Use the development
command first. For the full run, use `/home/jovyan/data/history` and
`--namespace curated`.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/apply_finance_corrections.py \
  /home/jovyan/data/cohort_1-dev-002 --namespace development
```

- Match by order ID and line number. Collapse identical requests and
  record their extra copies. Leave conflicting requests and missing
  order lines for Finance to review.
- A valid replacement needs a reason and request date. Its discount
  must be between zero and the gross line value, which is quantity
  times unit price. An existing correction with a different amount or
  reason goes to review.
- Set the approved line's discount and correction reason. Apply those
  values to all eligible targets, including any cancelled lines that
  need their history fixed. The promotion report keeps its existing
  rule of excluding cancelled lines from sales totals.
- Save the disposition of every distinct request in the private
  `finance_correction_audit` warehouse table. Its duplicate count
  reconciles each assessed request to the raw export.

The Spark merge uses a staged copy of the validated requests in a private
temporary directory. The first development plan tried to read the
target table through the merge source, which Spark rejected before
committing. Staging the source lets the merge operate independently.
The job verifies the accepted amounts and reasons and refreshes the
promotion report from its pinned inputs.

Each table commits independently. If the order change succeeds and a
later step fails, rerun the same command. Identical requests are already
applied, and the job refreshes the report if its input snapshots are
stale. [Iceberg 1.11.0 Spark writes](https://iceberg.apache.org/docs/1.11.0/spark-writes/)

### Development evidence

Application `local-1797324585587` reconciled 35 received records to
28 applied replacements, two exact extra copies, and five unmatched
requests. The order table retained 101,727 lines. The order snapshot
advanced from `4453205700751049957` to `1448459686412057283`, and the
report advanced from `7221828912633027874` to `3502136592018408083`.
The request audit snapshot is `6755970794064839984`.

Retry `local-1797324659631` applied zero updates and retained the order,
report, and request-audit snapshots.

### Full-cohort evidence

Application `local-1797324698420` reconciled 1,891 Finance records to
1,884 applied replacements, two exact extra copies, and five requests
with no matching order line. The order table retained 5,089,479 lines.
The refreshed promotion report retained all 74 promotions.

| Table | Before-correction snapshot | After-correction snapshot |
| --- | --- | --- |
| `lake.curated.order_lines` | `8570425457149446590` | `4006343571413747813` |
| `lake.curated.promotion_performance` | `3872886016782287889` | `7076347793726860559` |
| `lake.curated.finance_correction_audit` | — | `2721870100614104034` |

The full-cohort retry, `local-1797324799535`, verified zero updates and
retained all three snapshots. Independent Spark application
`local-1797324840898` calculated the promotion totals from both pinned
order snapshots and matched the saved reports. `FS2603A` was the only
promotion with a changed revenue measure. The other reported measures,
including the order counts, stayed the same.

| `FS2603A` promotion window | Before (GHS) | After (GHS) | Decrease (GHS) | Corrections included in sales |
| --- | ---: | ---: | ---: | ---: |
| Development export | 22,617.80 | 20,739.30 | 1,878.50 | 23 |
| Full cohort | 2,731,858.69 | 2,394,819.13 | 337,039.56 | 1,768 |

The full-cohort decrease is 12.34% of the original window revenue
(100 × 337,039.56 ÷ 2,731,858.69). The independent check also exercised
conflicting requests, duplicate records, a missing reason, a missing
order line, the gross line value ceiling, and retry classification
using synthetic input.

```sql
SELECT 'before' AS version, promotion_revenue_ghs
FROM lake.curated.promotion_performance VERSION AS OF 3872886016782287889
WHERE promo_code = 'FS2603A'
UNION ALL
SELECT 'after' AS version, promotion_revenue_ghs
FROM lake.curated.promotion_performance VERSION AS OF 7076347793726860559
WHERE promo_code = 'FS2603A';
```

## Rebuild one month

Run the [month rebuild](../work/jobs/rebuild_month.py) against the
same export as the existing tables. The verification flag compares
the published rows and affected promotion figures with the snapshots
present before the run. Use it with an unchanged export and a verified
full build or previous month run.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/rebuild_month.py \
  /home/jovyan/data/cohort_1-dev-002 \
  --namespace development --month 2026-03 --verify-against-current
```

For the full cohort, use `/home/jovyan/data/history` and `--namespace
curated`. The same command can be retried after a partial run. Each
Iceberg table commits independently, so wait for the promotion refresh
to finish before using the resulting report.

- Check the raw Parquet schemas and use event-time footer statistics
  to select clickstream files. This picks up March events even when
  the files arrived in April. Keep one hour of boundary data on each
  side to verify purchase clocks, then publish only March events.
- Select candidate order-line keys from the recorded clock range,
  including the first hour of April. Read all raw export versions of
  those keys, keep the latest version, correct its clock, and apply
  Finance's replacement rules to the resulting March lines.
- Overwrite using explicit lower and upper timestamps. Compare
  the paths, sizes, row counts, and spec IDs of every file outside the
  month before and after each history write. This checks outside-month
  row preservation through the unchanged files.
- Refresh promotions whose sale or eligible comparison window overlaps
  March using the whole window, including any days in another month.
  Verify that the remaining promotion rows still have their original values.

### Development verification

Application `local-1797325266407` compared the March 2026 rebuild with
the verified development full build. It matched all 99,302 shopper
events and 4,520 order lines, including 28 Finance corrections. It also
matched the full-build measures for `FS2603A`, `FS2603B`, and
`FS2603C`. The job preserved 24 shopper-event files and 23 order files
outside March.

Development retry `local-1797325386511` matched those same rows,
verified the same outside-month file counts, and took 107 wall-clock
seconds with full comparisons enabled.

### Full-cohort verification

The first full March 2026 run, `local-1797325503307`, selected 35
clickstream delivery files and matched the corrected full-build snapshots
at the row level. It published 4,951,418 shopper events and 233,853
order lines, including 1,884 Finance corrections. It verified 37
shopper-event files and 23 order files outside March were unchanged.
The three March promotions matched the full-build figures. All other
promotion rows stayed unchanged.

| Iceberg table in `lake.curated` | Full-build reference | First March rebuild | Second March rebuild |
| --- | --- | --- | --- |
| `shopper_events` | `938469440363607621` | `5595825231371313236` | `883060755951900577` |
| `order_lines` | `4006343571413747813` | `28039732705442745` | `1333058709383756467` |
| `promotion_performance` | `7076347793726860559` | `8769149697966674859` | `156269884537998579` |

The second full March run, `local-1797325996765`, matched the first
run's March rows and refreshed promotion figures. It verified that the
same 60 files outside March were unchanged. Both runs used the pinned
4 CPU, 6 GiB Spark container and full comparisons. They took 492
wall-clock seconds (8 min 12 s) and 334 seconds (5 min 34 s). Both
verified runs exceeded the under-three-minute target.

The first run's event log
recorded 2.64 GB of shuffle reads and 412.67 MB of disk spill across
successful tasks. Stage 22 took 78.26 s across 200 tasks. Stage 205
had a 1.50 s median task and a 49.02 s longest task. The shared
container high-water mark reached 6.00 GiB including file cache (since
service start), and its OOM counters remained at zero.

The second run recorded 2.58 GB of shuffle reads and zero disk spill.
Stage 22 took 42.93 s across 200 tasks. Stage 205's median task took
2.04 s and its longest took 6.13 s. The second run still exceeded the
target, so the timing comparison needs to include scans, joins, writes,
and verification alongside spill.

The tuning baseline will time the normal March command and time the
optional exact reference comparison separately. Keep the same cohort,
month, and container limits. Continue to verify complete month rows,
outside-month file identities, and affected promotion results when
comparing tuning changes.

### Cross-month promotion verification

Spark application `local-1797326836501` ran the March 2025 promotion
refresh using the existing development history snapshots. It refreshed
`FS2503A`, `FS2503B`, `FS2503C`, and April promotion `FS2504A`. The
April sale started at 21:00 on 2025-04-02 and its eligible prior-week
comparison started at 21:00 on 2025-03-26, both Ghana local time. The
refresh advanced the development report from snapshot
`3409528810736987808` to `7325578431641023928`. The April row recorded
the latest input snapshot and its comparison revenue matched the
reference report. The scoped check also verified unchanged measures for
the affected promotions and unchanged rows for all unrelated promotions.

The proposed 90-day rewrite remains a separate layout experiment.
