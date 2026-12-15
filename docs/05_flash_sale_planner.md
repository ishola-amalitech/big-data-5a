# Flash Sale Planner

**Version 1.1 · 2026-12-15**

## Decision Nana can make

Compare two proposed two-hour sales. For each plan, see what the category would
usually sell, what a similar promotion might add, the products to check with
the warehouse, and what would have to be true about costs for the sale to
break even. Adwoa can open the campaigns and ordinary dates behind the
forecast. This extends the lab's historical promotion report into a planning
tool.

The first example compares Fashion on Friday and Saturday, with an editable
start time and advertised discount. The category selector also supports the
other three catalogue categories. The history ends on 30 September 2026. The
default dates use that history for a demonstration. A live decision needs
refreshed exports plus Finance and warehouse inputs.

The multi-week ordinary forecast is a planning assumption for this tool.
The [promotion report](03_curated_history.md#promotion-performance) defines
the lab's historical lift measure and its prior-week comparison.

## How it works

1. The [Spark export](../work/jobs/export_planner_history.py) pins the
   `order_lines` and Finance audit Iceberg snapshots and reads the validated
   calendar and catalogue. It aggregates each two-hour category window by start date and
   hour. Orders count distinct order IDs in the category and window. Revenue
   is quantity × unit price minus recorded or corrected discount, in GHS.
   The lab report's status rule excludes cancelled lines and includes
   delivered, pending, and returned lines. Unit forecasts exclude free gifts.
   Campaign product totals reconcile to the same category-window totals
   before the job atomically publishes one aggregate JSON file.
2. The [forecast](../work/planner/model.py) takes the median of up to eight
   ordinary windows from the preceding 18 weeks with the same weekday and
   local hour. It requires at least three windows. It excludes overlapping
   promotions and the storefront cutover. It uses only observations available
   before the information cutoff. Monthly exports, later order versions,
   late cancellations, and applied corrections can delay a window's
   eligibility. A cancellation affects the date at which a slot can be
   used in replay and contributes zero to sales totals. The date for a
   correction comes from the applied audit record matching its line,
   replacement amount, and reason.
3. The planner uses up to eight earlier flash sales in the same category.
   It prefers a closer start hour, then the same weekday/weekend group,
   then more recent sales. Each comparable sale contributes an observed
   sale-to-ordinary ratio. Applying those ratios to the new ordinary forecast
   gives the median and the 10th–90th percentile scenario range. The dashboard
   flags cases with fewer than three comparable sales and lists the campaign
   codes and ordinary dates used.
4. For a different advertised discount, the planner recalculates past revenue
   on lines coded to each comparable campaign and holds order volume fixed.
   The generator draws the extra order volume independently of the discount
   rate. The 72 flash sales support an order-volume forecast and cost
   scenarios. Measuring the sales response to a deeper discount requires
   real campaign tests. Black Friday has two observations and a different
   duration, so it is excluded from the flash sale forecasts.
5. The stock table scales each comparable campaign's product units to the
   proposed category window. It shows up to eight products that sold in at
   least two comparables and have a median forecast of at least one unit.
   Category unit totals remain available when product evidence is thin.
   The warehouse must supply inventory, deliveries, and lead times to turn
   these figures into purchase quantities.

## Break-even

Use the dashboard's central estimates for an ordinary slot and a sale. The
**cost ceiling per extra order** is
`(sale revenue − ordinary revenue − campaign cost) ÷ extra orders`.
It applies when extra orders are positive and the extra revenue can cover the
entered campaign cost. The calculator assumes the same average variable cost
per order in both scenarios. Campaign cost starts at GHS 0 as an explicit,
editable assumption. The history contains list prices and sales values.
Actual product, payment, and fulfillment costs require Finance inputs.

If Nana enters a variable cost per order, the app also calculates modeled
contribution change and the extra order count needed. It subtracts that cost
from each scenario's revenue per order and holds the estimated promotional
revenue per order steady when solving for break-even. The calculation requires
positive contribution from each modeled additional order.

For example, GHS 13,000 extra revenue minus a GHS 3,000 campaign assumption
leaves GHS 10,000. With 80 extra orders, the scenario can absorb GHS 125 per
extra order. These are illustrative numbers. A promotion that changes basket
or fulfillment costs materially needs separate cost estimates for the two
scenarios.

## Run the app

Use the [lab setup](../README.md#local-setup) to start Spark and build the
curated history. Complete the [Finance step](04_iceberg_evolution.md#apply-finance-replacements)
and keep its before and after snapshots. Run the two exports once before
the review and again when you want to show a newer version of the warehouse.

```bash
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/export_review_data.py
docker compose exec -T spark spark-submit \
  /home/jovyan/work/jobs/export_planner_history.py \
  /home/jovyan/data/history --namespace curated \
  --dataset 'cohort_1 · full 1.0'
uv sync --locked
uv run --locked streamlit run work/planner/app.py \
  --server.address 127.0.0.1 --server.port 8501
```

Open [the local review dashboard](http://127.0.0.1:8501).
The Spark jobs read Iceberg and publish aggregate JSON under the ignored
`work/data/` directory. Streamlit uses DuckDB to run the interactive
queries locally against those exports and the saved benchmark CSVs.
The tabs show data from the recorded snapshot IDs. Spark runs when you
prepare the exports. Benchmark timings and recovery outcomes come from
the recorded Docker runs.

| Tab | What to show in the review |
| --- | --- |
| Curated history | Choose March 2026 to see 4,951,418 events and 233,853 order lines. Change to Latest 90 days and filter by category. |
| Promotion report | Select `FS2603A` to compare the sale with its prior-week window. Select `BLACKFRI25` to see an unavailable baseline caused by an overlapping promotion. |
| Schema & Finance | Switch between Before, After, and Side by side for any promotion. For `FS2603A`, revenue fell from GHS 2,731,858.69 to GHS 2,394,819.13. The order count stayed at 2,753 and the after schema shows the nullable `correction_reason` field. |
| Benchmarks | Switch between current and triple volume and compare Spark with resource-matched or laptop DuckDB. The query checks all 74 promotions. Show the saved timings, the rebuild target misses, and Adwoa’s 90-day experiment. |
| Recovery | Show the measured maintenance results and both recovery rehearsals. |
| Flash Sale Planner | Compare two sale slots, then change a discount or cost assumption. |
| Lab evidence | Show Nana’s recommendation, the Pandas memory tests, raw inventory and reconciliation. |

`REVIEW_DATA` overrides the current and historical review export at
`work/data/review.json`. The exporter defaults to the audited full-cohort
snapshot pair in the [Finance evidence](04_iceberg_evolution.md#full-cohort-evidence).
A fresh warehouse has different snapshot IDs. Pass
`--before ORDER_SNAPSHOT REPORT_SNAPSHOT --after ORDER_SNAPSHOT REPORT_SNAPSHOT`
to the export command using the IDs from that run. The before order
snapshot should predate the schema change.

`PLANNER_DATA` overrides the planner export at `work/data/planner.json`.
`BENCHMARK_DATA_DIR` overrides the saved reports directory
`work/data/benchmarks/`. To regenerate all six benchmark CSVs used by
the tabs, use the [benchmark runner](06_benchmark_workload.md#run-the-comparison)
for both volumes with run names `lab5a-<profile>-<dataset>`. The profile
values are `spark`, `duck-matched`, and `duck-laptop`. Use
`history` and `history-3x-benchmark` for the dataset values.

For development, substitute `/home/jovyan/data/cohort_1-dev-002`,
`--namespace development`, `--dataset 'cohort_1 · development 0.02'`, and
`--out /home/jovyan/work/data/planner-dev.json`. Open it with
`PLANNER_DATA=work/data/planner-dev.json` or pass that path to the replay.

```bash
uv run --locked python work/planner/backtest.py work/data/planner.json
```

## Verification and limits

The full-cohort review export returned 3,658 day-and-category rows and
74 promotions. The history sums matched 107,493,893 curated events and
5,089,479 order lines. Streamlit tests exercised all seven tabs, the
date and category filters, both Finance versions, an unavailable
baseline, and all four current- and triple-volume benchmark comparisons.
Each benchmark comparison matched all 74 promotions.

The 4 CPU / 6 GB Spark lab container ran the export on both assigned
`cohort_1` scales. Development application `local-1797328664831` at 0.02
scale produced 16,026 category slots and 1,907 campaign-product rows
from snapshot `8031954406760123812`. Full-history application
`local-1797328700141` at 1.0 scale produced 17,351 category slots and
16,813 campaign-product rows from snapshot `1333058709383756467`,
with 1,768 applied Finance corrections on eligible lines. The matching Finance
audit snapshots were `6755970794064839984` for development and
`2721870100614104034` for full history. The March Fashion window
reconciled to 2,753 orders and GHS 2,394,819.13 from that snapshot.
Both exports included all 74 campaigns and passed the product-unit
reconciliation. The container ran Spark 4.1.2 and Iceberg 1.11.0.
The local app was exercised with Python 3.13.18 and Streamlit 1.68.0.
The smoke test covered both plans, a discount change, and editable costs
on each export. The revised development export preserved all 15,888
original slot totals and added 138 zero-sales slots whose lines were
all cancelled.

Independent Spark application `local-1797328856119` verified that a
late cancellation delays a slot's availability without contributing
to its sales totals. A competing Finance request in the fixture left
the applied request's date intact. The same check confirmed the current
March Fashion report at GHS 20,739.30 for development and GHS
2,394,819.13 for the full cohort.

The nine July–September 2026 flash sales qualified on both scales. MAE is
the sum of the absolute forecast errors divided by nine. Revenue errors
are in GHS per campaign and order errors are orders per campaign.

| Cohort scale | Method | Order MAE | Revenue MAE (GHS) |
| --- | --- | ---: | ---: |
| 0.02 | Ordinary days | 55.44 | 132,058.00 |
| 0.02 | Comparable flash sales | 18.55 | 97,859.05 |
| 0.02 | Regularized regression | 24.79 | 122,834.19 |
| 1.0 | Ordinary days | 3,033.11 | 9,005,683.03 |
| 1.0 | Comparable flash sales | 286.45 | 5,481,304.22 |
| 1.0 | Regularized regression | 559.36 | 5,468,722.04 |

Keep comparable flash sales in the app. The full-scale regression reduced
revenue MAE by GHS 12,582.18 but increased order MAE by 272.91 orders.
Orders feed the stock shortlist and the break-even calculation.
On full history the historical range included actual orders for 7 of 9
sales and actual revenue for 5 of 9. Development coverage was 6 of 9
on both measures. Revenue uncertainty remains material.

In the full-cohort opening example, the 9 October 2026 Fashion sale
at 18:00 and 20% off uses eight ordinary Fridays and eight earlier
Fashion campaigns. It projects 3,725 sale orders versus 328 ordinarily.
Central after-discount revenue is GHS 1,260,728 versus GHS 102,295
ordinarily, with a GHS 1,077,196–2,225,454 sale scenario range. The
currency and order counts are rounded for display. With a GHS 3,000
campaign-cost assumption, the projected cost ceiling is about GHS 340
per extra order (`(1,260,728 − 102,295 − 3,000) ÷ (3,725 − 328)`,
using the displayed estimates). The figures represent a forecast under
the example assumptions.

The replay forecasts each flash sale from July through September 2026 using
data dated before the sale, then compares with actual outcomes in the pinned
snapshot. The reported range coverage is the number of actual values inside
the historical scenario range divided by the number of replayed sales. It is
the observed rate in this cohort. The replay approximates availability using
known export dates and Finance request dates. Reconstructing the exact inputs
Nana could see at each cutoff would require prior line versions.

The model comparison uses an ordinary-only baseline, the dashboard's matched
campaigns, and a regularized log-ratio regression fitted separately at each
replay cutoff. The regression uses category, start hour, and weekend status.
The experiment assesses point forecast error in orders and GHS. The
dashboard keeps the comparable campaigns visible so Nana can inspect the
evidence directly.

The submission review reran both saved exports through the planner.
Both plans rendered, changing the advertised discount repriced the
revenue while holding the modeled order count, and entering campaign
and variable costs showed the break-even result. Both exports matched
the independently checked March Fashion order counts and revenue.
The full-history replay reproduced the nine-campaign results above.
