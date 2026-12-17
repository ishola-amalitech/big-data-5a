# Promotion workload benchmark

This comparison measures how Spark and DuckDB run the workload from
[Adwoa's supplied Pandas script](../provided_resources/analyst_promo_report.py).
The report rules below are for the benchmark. Nana's decision figures
come from the [curated promotion report](03_curated_history.md#promotion-performance),
which applies the data fixes and uses a comparison window.

## Inputs and volumes

| Volume | Input | Clickstream rows | Order lines |
| --- | --- | ---: | ---: |
| Development check | `/home/jovyan/data/cohort_1-dev-002` | 2,165,073 | 106,023 |
| Current volume | `/home/jovyan/data/history` | 107,923,388 | 5,310,290 |
| Triple volume | Derived export `/home/jovyan/data/history-3x-benchmark` | 323,770,164 | 15,930,870 |

Read all raw clickstream and order Parquet files recursively, joined to
the product catalogue. Use the promotion calendar from the same export.
Read supported source variants with explicit types. Keep both storefront
formats and every raw delivery or order version so each engine counts
the same input rows as Pandas.

The supplied generator caps `--scale` at 2.0. The
[triple-volume job](../work/jobs/build_triple_benchmark_export.py)
wrote three copies of each full-volume delivery under a separate
directory. It prefixed non-null event and order IDs by copy, using the
same prefix for order IDs in the event and order exports. This preserves
versions and resends inside each copy and triples distinct orders
across copies. One catalogue and calendar are shared.
This construction measures load from repeating the existing history at
larger volume. It represents the same calendar, category mix, and
within-copy data problems. The expected threefold counts and revenue
are arithmetic checks.

| Source | Current files | Current bytes | Triple files | Triple bytes | Triple compression |
| --- | ---: | ---: | ---: | ---: | --- |
| Clickstream | 9,229 | 2,058,856,263 | 27,687 | 6,572,741,119 | 90 Snappy, 27,597 Zstandard |
| Orders | 25 | 97,958,096 | 75 | 308,247,993 | 75 Snappy |

The derived export changes identifier lengths and rewrites row groups.
Its physical bytes differ from exactly three times the original bytes.
Both engines use the same derived files and manifest.

## Metric rules

| Output or rule | Benchmark definition |
| --- | --- |
| Promotion row | One row per calendar code, with its category and start timestamp. |
| Time window | Ghana local time (UTC+00). Use `starts_at_local <= timestamp < ends_at_local` and each order's recorded timestamp. |
| Category | Match the catalogue category using a left join on product ID. `ALL` includes every category and rows with no catalogue match. |
| Views | Count raw events labeled `page_view`. |
| Cart adds | Count raw events labeled `cart_add`. |
| Purchases | Count raw events labeled `purchase`. |
| Orders | Count distinct non-null order IDs on eligible lines. The supplied rule excludes `cancelled`. |
| Revenue (GHS) | Sum quantity × unit price − recorded discount over eligible lines. Round at the promotion level to two decimal places. |
| View-to-buy | Divide purchases by views and round to four decimal places. Leave blank with zero views. |

The legacy benchmark uses the supplied label filters, order clock,
status rule, and discounts. It counts repeated raw deliveries and
includes older order versions under those rules. Its output is a
workload reference for comparing engines. The [data findings](02_data_findings.md)
explain the impact of those choices on the business figures.

## Reconcile each engine's output

Emit the supplied CSV columns. Check all 74 promotion keys, their
category and start time, the four counts, revenue to the cent, and the
conversion ratio to four decimal places. Compare by promotion code so
the order of rows is independent of the engine. A failed or incomplete
run has no comparable output, so retain its exit status and memory
evidence.

The reference CSV for the development check is
`work/data/benchmarks/pandas-cohort_1-dev-002.csv`. It was recovered
from the successful `lab5a-cohort1-pandas-002` container's
`/tmp/baseline_report.csv` and contains 74 distinct promotion rows.
The benchmark folder is Git-ignored.
[Pandas run evidence](01_runtime_report.md#pandas-baseline-with-cohort_1)

```bash
uv run --locked python work/benchmarks/compare_promotion_reports.py \
  work/data/benchmarks/pandas-cohort_1-dev-002.csv \
  work/data/benchmarks/lab5a-spark-small-v1.csv
```

The [comparison script](../work/benchmarks/compare_promotion_reports.py)
also compares DuckDB with the Pandas reference at development scale
and Spark with DuckDB at current and triple volume. At triple volume,
also check that each engine's counts and revenue are three times its
matching full-volume results, with the same conversion ratio.

## Run the comparison

Use the [shared SQL job](../work/jobs/benchmark_promotion_report.py) and
[pinned container runner](../work/benchmarks/run_promotion_benchmark.sh).
Run the download command once from the repository root with Spark running.
It stages the DuckDB 1.5.4 wheel in the shared `work/data/benchmarks/wheels/`
directory. Both container profiles use that wheel, and installation is
outside the measured query. Each aggregate CSV is written under
`work/data/benchmarks/` by default. Pass a unique run name. To redirect the
reports, set `BENCHMARK_OUTPUT_DIR` to an absolute container path on a writable
mount that supports hard links. An existing CSV is protected from replacement.

```bash
docker compose exec -T spark python -m pip download --only-binary=:all: --no-deps \
  duckdb==1.5.4 -d /home/jovyan/work/data/benchmarks/wheels

docker compose run -T --no-deps --rm --entrypoint python spark \
  /home/jovyan/work/jobs/build_triple_benchmark_export.py \
  --source /home/jovyan/data/history \
  --out /home/jovyan/data/history-3x-benchmark

bash work/benchmarks/run_promotion_benchmark.sh spark spark history lab5a-spark-current-repeat
bash work/benchmarks/run_promotion_benchmark.sh duckdb spark history lab5a-duck-matched-current-repeat
bash work/benchmarks/run_promotion_benchmark.sh duckdb pandas history lab5a-duck-laptop-current-repeat
```

Use `history-3x-benchmark` for the matching triple-volume runs. The
comparison script's `--scale-factor 3` checks the full and triple reports
for one engine. DuckDB uses 2 threads and a 1,200 MiB internal memory
limit in the laptop profile, and 4 threads and 4,400 MiB internally
in the Spark profile. Docker enforces the outer limits. The locked
engine dependency and Spark package versions are recorded in the lab
configuration.

For example, these two saved runs verify engine agreement at current
volume. Use the CSV filenames for the run names you passed to the runner.

```sh
uv run --locked python work/benchmarks/compare_promotion_reports.py \
  work/data/benchmarks/lab5a-spark-history.csv \
  work/data/benchmarks/lab5a-duck-matched-history.csv
uv run --locked python work/benchmarks/compare_promotion_reports.py \
  --scale-factor 3 \
  work/data/benchmarks/lab5a-spark-history.csv \
  work/data/benchmarks/lab5a-spark-history-3x-benchmark.csv
```

## Timing contract

- Time from command launch through finished report output with a monotonic
  clock. Keep input generation, package installation, and the separate CSV
  comparison outside the timed run.
- Use fresh one-off runs from the provided lab services at their pinned
  settings. The Spark profile is 4 CPUs and 6 GiB with no swap. The
  laptop profile is 2 CPUs and 2 GiB with no swap. Record the supplied
  Pandas and the DuckDB laptop runs. For a resource-matched comparison,
  run Spark and DuckDB in the Spark profile, retaining the DuckDB laptop
  result as its own measurement.
- Record engine versions, memory and CPU limits, worker settings, row
  and file counts, bytes, time, peak container memory, exit status, and
  OOM evidence. For Spark, retain the application ID and stage metrics.
  Record the order of runs and whether any cache was reset. Keep repeated
  measurements individually and report a median when repeating the same setup.
- Time the operational full curated rebuild and March-only rebuild
  under their normal settings for the 20-minute and three-minute
  targets. Time the optional exact snapshot comparison separately.
  Use the established outside-month and row-level checks to verify any
  tuning change.

## Measured promotion workloads

Runs on 2026-12-15 used Spark 4.1.2 or DuckDB 1.5.4 in the supplied
`quay.io/jupyter/pyspark-notebook:2026-07-13` image. At each measured
full volume the order was DuckDB laptop, Spark, then resource-matched
DuckDB. These are single runs. The host cache was left in its normal
state. Peak memory is the Docker cgroup high-water mark including file
cache. The input size includes the product Parquet file. Current
volume used 9,255 Parquet files and 2,156,846,332 bytes. Triple volume
used 27,763 files and 6,881,021,085 bytes.

| Volume | Engine and profile | CPU / GiB | Elapsed (s) | Peak (MiB) | Process exit | OOM kills |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 0.02 | Spark | 4 / 6 | 129.720 | 1,700.4 | 0 | 0 |
| 0.02 | DuckDB laptop | 2 / 2 | 16.976 | 580.3 | 0 | 0 |
| 1.0 | Spark | 4 / 6 | 115.872 | 2,329.8 | 0 | 0 |
| 1.0 | DuckDB matched | 4 / 6 | 17.728 | 703.5 | 0 | 0 |
| 1.0 | DuckDB laptop | 2 / 2 | 21.676 | 1,005.3 | 0 | 0 |
| 3.0 | Spark | 4 / 6 | 188.896 | 3,669.0 | 0 | 0 |
| 3.0 | DuckDB matched | 4 / 6 | 37.004 | 1,977.1 | 0 | 0 |
| 3.0 | DuckDB laptop | 2 / 2 | 63.620 | 2,048.0 | 0 | 0 |

All reports reconciled on 74 promotion keys at their matched scale.
The development reports also reconciled to Pandas. For each engine
and profile with both volumes, all additive counts and revenue at
triple volume were exactly three times the current result, and the
conversion ratios matched.

Spark event logs are `local-1797332360571` at development scale,
`local-1797335351192` at current volume, and `local-1797335569060`
at triple volume. The Spark development wall time exceeded the
current-volume time on this host, so the small result serves as a
correctness check and cannot establish a scaling rate.

The [engine decision](../decisions/ADR-001-execution-engine.md)
uses the promo workload as evidence for a single-machine reporting
option. The curated rebuild and 90-day query estimates use their
own measurements.
