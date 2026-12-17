# Runtime report

## Assigned cohort setup

The local `.env` sets `COHORT=cohort_1`, the instructor-assigned seed.
Compose passes it to Spark. The development exports use the
`cohort_1-dev-002`, `cohort_1-dev-003`, and `cohort_1-dev-005` folders.

### Pandas baseline with `cohort_1`

On 2026-12-14 these runs used the supplied Pandas script in a fresh
container per scale on the same Docker Desktop / WSL 2 lab host. Each
container had 2 CPUs, 2 GiB of RAM and no additional swap. The lab image
was `quay.io/jupyter/pyspark-notebook:2026-07-13` with Python 3.13.14,
Pandas 2.2.3, NumPy 2.4.6 and PyArrow 24.0.0. Input row
counts come from the Parquet footers. Peak container memory includes file
cache. Docker confirmed one OOM kill for each failed run.

| Export | Scale | Clickstream rows | Order lines | Elapsed | Peak Pandas RSS | Peak container memory | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `cohort_1-dev-002` | 0.02 | 2,165,073 | 106,023 | 42.81 s | 1,544.21 MiB | 1,492.83 MiB | Exit 0, 74 promotion rows |
| `cohort_1-dev-003` | 0.03 | 3,236,230 | 159,680 | 47.24 s | 2,108.67 MiB | 2,048.00 MiB | Exit 137, OOM |
| `cohort_1-dev-005` | 0.05 | 5,396,923 | 265,662 | 43.56 s | 2,106.95 MiB | 2,048.00 MiB | Exit 137, OOM |

The largest tested successful scale was 0.02. Both larger runs were killed
before reporting that the inputs had loaded. A successful exit establishes
that the script completed at that scale. The data findings document known
errors in its promotion metrics. Spark's Docker limits were also rechecked
at 4 CPUs, 6 GiB and no additional swap. Timings are single runs on this host.
[Data findings](02_data_findings.md#assigned-cohort-cohort_1)

### Reproduce the measured runs

The measurement wrapper runs Adwoa's original script as a child process,
forwards `--data` and `--out`, and preserves the exit
status, including 137 when the child receives `SIGKILL`. It uses Python's
process accounting and Linux cgroup v2 counters inside the container.
[measure_pandas.py](../work/benchmarks/measure_pandas.py)

From the project root, select a scale and export name from the table.
Run the generator only for an empty or absent output folder. The named
baseline containers are `lab5a-cohort1-pandas-002`, `-003`, and `-005`
with the same prefix. Use a fresh container name for another measurement.

```bash
scale=0.02
dataset=cohort_1-dev-002
run=lab5a-cohort1-pandas-002-repeat

docker compose exec -T spark bash -c \
  'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --scale "$1" --out "/home/jovyan/data/$2"' \
  bash "$scale" "$dataset"
docker compose --profile baseline run -T --name "$run" \
  pandas /home/jovyan/work/benchmarks/measure_pandas.py \
  --data "/home/jovyan/data/$dataset" --out /tmp/baseline_report.csv
```

The wrapper prints one `BENCHMARK` JSON line with the command, elapsed
time, CPU time, peak memory, memory limit, OOM kill count, and exit code.
Elapsed time measures the Pandas process from launch to exit. CPU time
adds the time spent across its threads. Peak RSS measures the Pandas
process's resident memory. Peak cgroup memory covers the whole container,
including file cache, and is the measure to compare with the memory limit.

The commands keep each named container after it exits. Retrieve the
measurements with `docker logs "$run"`. If the entire
container is killed before the wrapper can print its summary, check
`docker inspect` for `OOMKilled` and `docker events` for an `oom` event.

### Spark setup verification

Docker confirmed 4 CPUs and 6 GiB of RAM with no swap for Spark. A
`spark-submit` smoke job ran Spark 4.1.2 in local mode, confirmed that
`SHOW NAMESPACES IN lake` succeeds, and counted 10 synthetic rows.
The live UI returned HTTP 200 for application `local-1796901105892`.
The history server indexed the same application as completed. The history
container inherits the image's Jupyter health check, so its Docker health
status can show unhealthy while the history endpoint is working.

### Local setup variables

| Variable | How the lab uses it |
| --- | --- |
| `COHORT` | Compose passes the assigned seed to Spark. The generator uses it with the selected scale to reproduce the export. |
| `WORK_DIR` | Defaults to `./work` on the host. Spark and Pandas mount it at `/home/jovyan/work`, where the measurement wrapper is available under `benchmarks/`. |
| `JUPYTER_TOKEN` | Authenticates access to JupyterLab. Set it in the local `.env` and keep the value out of Git and reports. |
| `JUPYTER_PORT`, `SPARK_UI_PORT`, `SPARK_UI_PORT_2`, `HISTORY_PORT` | Set the host ports for JupyterLab, the live Spark UI, a second Spark UI, and the history server. The defaults are 8888, 4040, 4041, and 18080, respectively. |
| `BASELINE_DATASET` | Selects the raw export for the standard Pandas Compose command and defaults to `history`. The measured runs select the export explicitly with `--data`. |

See the checked-in defaults in the [.env example](../.env.example).

The first full Spark build and its
timing are in the [curated-history report](03_curated_history.md#first-full-cohort-run).
The [March-only rebuild runs](04_iceberg_evolution.md#full-cohort-verification)
record the monthly timings and their misses. The
[promotion workload report](06_benchmark_workload.md#measured-promotion-workloads)
records the matching Spark and DuckDB results at the small, current,
and triple volumes. The [execution engine decision](../decisions/ADR-001-execution-engine.md)
summarizes the implications for single-machine reporting.

## Spark task evidence for the equivalent promotion query

These runs used Spark 4.1.2 in local mode at 4 CPUs and 6 GiB. In the
history server, open each application by ID and select the stage on
the Stages tab. The elapsed stage times can overlap. Task times measure
finish minus launch for successful tasks.

| Raw volume | Application | Stage | Stage time (s) | Tasks | Median task (ms) | Longest task (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Current | `local-1797335351192` | 0, Parquet metadata | 57.668 | 9,199 | 20 | 388 |
| Current | `local-1797335351192` | 5, event-side query | 33.778 | 303 | 208 | 4,936 |
| Triple | `local-1797335569060` | 1, Parquet metadata | 62.527 | 10,000 | 20 | 177 |
| Triple | `local-1797335569060` | 7, event-side query | 80.357 | 910 | 165.5 | 5,492 |

The full application read 3,422,941 shuffle bytes at current volume and
9,396,176 at triple volume. Both reported zero memory and disk spill.
The longest event-side tasks took 23.7 and 33.2 times the median,
respectively. That indicates uneven task durations. The timings alone
cannot identify a hot key or isolate its effect from uneven file reads,
filter selectivity or scheduling. The metadata stage at current volume
spent 57.668 s across thousands of individually short tasks.

With the project mounted and history server available, extract the same
task metrics from the underlying event log:

```sh
app=local-1797335351192
docker compose exec -T spark python /home/jovyan/work/benchmarks/spark_event_evidence.py \
  "/home/jovyan/lake/spark-events/eventlog_v2_${app}"
```

## Should we rewrite the last 90 days?

The experiment used `cohort_1` at full volume and copied the 90-day
slice from **2026-07-03 inclusive to 2026-10-01 exclusive** into scratch
Iceberg tables. It exercised the proposed day-and-category layout and
left the live tables intact. The order control came from snapshot
`1333058709383756467`, with 759,730 in-window rows. The event control
came from `883060755951900577`, with 16,034,761 in-window rows. Control
file counts and bytes cover files overlapping the window, including
any out-of-window rows stored in those same files. The scratch files
contain only in-window rows.

| Table and layout | Compression | Target file size | Files | Stored bytes | Rewrite (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| Orders, existing monthly | Zstandard | 512 MiB | 3 | 21,969,106 | — |
| Orders, daily by category | Zstandard | 512 MiB | 360 | 24,712,839 | 12.166 |
| Orders, daily by category with smaller files | Zstandard | 16 KiB | 904 | 28,273,681 | 11.268 |
| Orders, daily by category | Snappy | 512 MiB | 360 | 33,377,210 | 6.126 |
| Shopper events, existing monthly | Zstandard | 512 MiB | 6 | 378,654,786 | — |
| Shopper events, daily by category | Zstandard | 512 MiB | 450 | 316,583,603 | 82.573 |

The target sets a writer preference. A day-and-category partition can
end up with one much smaller file when it contains less than the target.
For example, the 360 daily Zstandard order files averaged 68,647 bytes
each (`24,712,839 / 360`, rounded).
[Iceberg 1.11 write properties](https://iceberg.apache.org/docs/1.11.0/configuration/#write-properties)

| Query | Layout | Elapsed (s) | Spark task input bytes |
| --- | --- | ---: | ---: |
| All-category order revenue across 90 days | Existing | 4.468 | 1,029,144 |
| All-category order revenue across 90 days | Daily Zstandard | 6.496 | 19,175,047 |
| All-category order revenue across 90 days | Small daily Zstandard | 8.641 | 26,786,707 |
| All-category order revenue across 90 days | Daily Snappy | 4.771 | 21,255,919 |
| Fashion order revenue over the last seven days | Existing | 0.881 | 942,174 |
| Fashion order revenue over the last seven days | Daily Zstandard | 0.434 | 486,892 |
| Fashion order revenue over the last seven days | Small daily Zstandard | 0.473 | 675,513 |
| Fashion order revenue over the last seven days | Daily Snappy | 0.326 | 502,242 |
| Fashion shopper-event counts on the final day | Existing | 1.064 | 157,198 |
| Fashion shopper-event counts on the final day | Daily Zstandard | 0.355 | 8,858 |

Every order variant matched both control query results exactly (360
day/category groups and seven day groups). Event counts matched all four
action groups. Task input bytes come from completed Spark tasks tagged
with the query's job group. They reflect the bytes Spark recorded for the
query with column projection and pruning. Stored file sizes come from
Iceberg metadata and cover every column. The experiment ran each query
once in a fixed order without clearing caches.

The narrow event lookup took about a third of its original time
(`0.355 / 1.064`) and read 94.4% fewer task input bytes
(`1 - 8,858 / 157,198`). The daily Zstandard order layout reduced the
Fashion query from 0.881 s to 0.434 s, while the broad Adwoa query rose
from 4.468 s to 6.496 s. Making still smaller files produced 904 order
files, the slowest broad scan, and no further reduction in narrow-query
time relative to daily Zstandard. Snappy wrote the same number of daily
order files faster in this run, with 35.1% more stored bytes
(`33,377,210 / 24,712,839 - 1`).

Keep the evolved spec for new writes and leave the old 90-day files in
place. Consider a targeted event rewrite after Module 5B measures how
often it uses the narrow lookup. Adwoa's observed broad query gives no
reason to backfill both tables.

Reproduce with a fresh run name to create a separate scratch namespace.
Application `local-1797335842239` took 158.915 s overall, reached the
6 GiB container limit and finished with zero OOM kills. Stage 158, the
event write's largest stage, read 1,472,820,016 shuffle bytes and had
zero disk spill. Its five tasks had a 54,352 ms median and a 56,052 ms
maximum.

```sh
bash work/benchmarks/run_curated_benchmark.sh layout lab5a-layout-v2
```

## Execution tuning and rebuild targets

Every trial used 4 CPUs, 6 GiB, no swap, and a 4 GiB Spark JVM.
The development trials ran the March 2026 repair on the `cohort_1`
0.02 export. They all used the same reference checks. At full scale,
the operational run measures the complete repair, including the checks
it always performs as part of writing and reconciling the affected
tables. The optional `--verify-against-current` comparison adds a
two-way comparison with the preceding snapshot. The job prints that
time separately for shopper events, order lines, and promotion metrics.

The original event grouping first groups identical raw payloads, then
compares the distinct payloads by event ID. The experimental setting
`spark.lab5a.event_grouping=single_id` instead groups by ID once and
compares the minimum and maximum of the complete payload. Both approaches
use the original event labels, prices and storefront generation when
deciding whether copies are identical. The experimental setting retains
a single copy only when all versions agree. An ID with conflicting
payloads still stops the build.

The other knobs are the starting number of post-shuffle partitions,
Adaptive Query Execution (which can adjust the plan after stages have
run), and the file input partition byte limit. A file input partition
can draw from several physical files. Changing that execution setting
does not change the Iceberg partition spec or rewrite any files by
itself.

For example, these two development runs differ only in whether AQE is
enabled. The settings and output comparisons are logged by each run.
Use fresh container names on each repetition.

```sh
bash work/benchmarks/run_curated_benchmark.sh development-verify lab5a-tuning-aqe-check \
  --conf spark.lab5a.event_grouping=single_id --conf spark.sql.shuffle.partitions=64
bash work/benchmarks/run_curated_benchmark.sh development-verify lab5a-tuning-no-aqe-check \
  --conf spark.lab5a.event_grouping=single_id --conf spark.sql.shuffle.partitions=64 \
  --conf spark.sql.adaptive.enabled=false
```

### Development before and after

| Trial | Event grouping | Initial shuffle partitions | AQE | Input split (MiB) | Wall (s) | Optional exact checks (s) | Peak (MiB) | Application |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| Default | Payload then ID | 200 | On | 128 | 110.497 | 8.915 | 3,007.1 | `local-1797336005073` |
| Default repeat | Payload then ID | 200 | On | 128 | 96.318 | 8.322 | 2,946.6 | `local-1797336115287` |
| ID grouping and fewer shuffle partitions | One group per ID | 64 | On | 128 | 100.273 | 13.174 | 2,679.8 | `local-1797336212999` |
| AQE off | One group per ID | 64 | Off | 128 | 91.823 | 9.842 | 2,424.1 | `local-1797336314654` |
| Smaller input splits | One group per ID | 64 | On | 64 | 91.269 | 9.694 | 2,535.3 | `local-1797336409347` |
| ID grouping only, later in the day | One group per ID | 200 | On | 128 | 233.975 | 18.608 | 3,423.5 | `local-1797345305414` |

Each row matched the existing March event, order, and promotion results
and reported zero OOM kills. A setting without the required `spark.`
prefix was ignored in the second run, so its measured workload is a
default repeat. The shell wrapper also errored after that Spark job
finished. The child logged exit code zero and completed the exact
comparisons. Subsequent trials passed and logged the effective settings.
The run order is the table order. Host caches were left in their normal
state. The 14.179 s spread between default measurements is larger than
the 9.004 s difference between the two AQE-on trials at 128 and 64 MiB.
Treat the faster configurations as candidates and use the full cohort
to check whether the differences hold at scale.

| Trial | Whole-job shuffle read (bytes) | Event reconciliation stage | Tasks | Median task (ms) | Max task (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 62,784,874 | 22 | 200 | 101 | 606 |
| ID grouping and fewer shuffle partitions | 43,320,180 | 19 | 64 | 221.5 | 873 |
| AQE off | 43,708,529 | 14 | 64 | 272 | 1,049 |
| Smaller input splits | 43,288,306 | 19 | 64 | 243 | 1,093 |
| ID grouping only, later in the day | 54,740,858 | 19 | 200 | 219 | 1,044 |

These five runs logged zero memory and disk spill. Fewer tasks did more
work per task in the reconciliation stage. For example, stage 19 of the
128 MiB trial read 8,463,021 shuffle bytes across 64 tasks and stage 22
of the default run read 9,326,413 bytes across 200. The grouping and
shuffle-count changes are combined in that comparison. With ID grouping,
AQE on, and 128 MiB splits, 200 shuffle partitions used 54,740,858 bytes
overall and 64 used 43,320,180. Their stages receiving the event shuffle
used 8,755,360 and 8,463,021 bytes, respectively. The 200-partition trial
ran later in the day when the full-cohort repeat also ran slower.
Use the controlled settings and task metrics to compare work. The
wall times alone do not isolate the effect of the partition count.

### Full-cohort March repair

| Trial | Wall (s) | Optional exact checks (s) | Peak (MiB) | Application |
| --- | ---: | ---: | ---: | --- |
| Operational default | 254.654 | — | 5,765.4 | `local-1797336501930` |
| 64 partitions, 64 MiB input splits, one group per event ID, AQE on | 253.112 | 42.889 | 5,654.7 | `local-1797336759864` |
| Same tuning, operational run | 515.258 | — | 4,727.2 | `local-1797344793164` |

The default run missed the 180 s limit by 74.654 s. The tuned run
included exact checks against the previous snapshots. Subtracting
their measured `37.700 + 4.457 + 0.732` s gives an operational
estimate of **210.223 s** for that run. This estimate remains 30.223 s
above the target. The standalone operational run later in the day took
515.258 s and also missed. The event preparation phase alone rose to
275.657 s from 100.384 s in the earlier tuned run. That run took place
after the full test and a gap of more than an hour. Host caches were
left in their normal state. The different run windows and CPU times
show enough variation to keep the baseline configuration for routine
repairs and treat 210.223 s as an estimate for the earlier run only.

All three runs rebuilt 4,951,418 shopper events and 233,853 order lines
including 1,884 applied Finance corrections. They verified 37 event
files and 23 order files outside March stayed identical. Each refreshed
three affected promotions. The tuned verification run additionally
checked every March event and order row and all three promotion
outcomes against the previous snapshots. All three had zero OOM kills.

| Phase (s) | Operational default | Tuned with exact checks | Tuned operational |
| --- | ---: | ---: | ---: |
| Prepare events | 108.833 | 100.384 | 275.657 |
| Prepare orders | 53.376 | 34.983 | 73.746 |
| Publish events | 44.327 | 68.700 | 63.347 |
| Publish orders | 11.862 | 9.779 | 14.013 |
| Refresh promotions | 17.830 | 18.012 | 31.636 |

The event stage that reconciles raw rows took 37.104 s by default (stage
22, 200 tasks, 652.5 ms median, 2,676 ms maximum). Tuned, it took
41.486 s (stage 19, 64 tasks, 2,384 ms median, 5,946 ms maximum).
Its shuffle read fell from 452,438,088 to 429,896,929 bytes. The
longest task moved closer to the median, while each task processed
more data and the stage got longer. Both runs logged zero disk and
memory spill. The tuned verification application read 2,142,994,035
shuffle bytes including the exact checks, versus 1,600,369,366 for
the operational default. In the tuned run, the exact event comparison's shuffle stage
181 alone read 928,469,930 bytes. Use the stage-level comparison to
assess grouping and avoid treating whole-job shuffle totals for the
different verification scopes as a clean comparison. In the later
standalone run, stage 19 read the same 429,896,929 shuffle bytes and
spent 92.215 s over the same 64 tasks, compared with 41.486 s earlier.
It showed a 4,669 ms median and a 17,045 ms maximum with zero disk
or memory spill. The same stage did the same shuffle work at widely
different speeds.

```sh
bash work/benchmarks/run_curated_benchmark.sh month lab5a-march-default-repeat
bash work/benchmarks/run_curated_benchmark.sh month-verify lab5a-march-tuned-verify-repeat \
  --conf spark.lab5a.event_grouping=single_id --conf spark.sql.shuffle.partitions=64 \
  --conf spark.sql.files.maxPartitionBytes=67108864
bash work/benchmarks/run_curated_benchmark.sh month lab5a-march-tuned-operational-repeat \
  --conf spark.lab5a.event_grouping=single_id --conf spark.sql.shuffle.partitions=64 \
  --conf spark.sql.files.maxPartitionBytes=67108864
```

### Full-cohort rebuild through Finance corrections

The tuned fresh rebuild ran in `lake.benchmark_curated` at 4 CPUs and
6 GiB. It used 64 initial shuffle partitions, AQE on, a 64 MiB input
split, and one group per event ID. The measured interval starts with
the raw export already present and stops after the corrected
promotion metrics and Finance audit commit. It excludes the separate
comparison against the live tables.

| Phase | Wall (s), whole-second phase measurements | Application |
| --- | ---: | --- |
| Build and verify shopper events | 1,525 | `local-1797337017087` |
| Build and verify order lines | 167 | `local-1797338541764` |
| Build and verify promotion performance | 62 | `local-1797338706593` |
| Add the Finance reason column | 17 | `local-1797338767273` |
| Evolve the partition spec | 14 | `local-1797338784848` |
| Apply Finance replacements and refresh promotion results | 83 | `local-1797338800334` |

The timed command took **1,867.692 s (31 min 7.692 s)**, missing the
20-minute target by 667.692 s. It reached the 6 GiB memory cap and
finished with zero OOM kills. The first three phases account for
about **1,754 s (29 min 14 s)**, compared with 1,793 s for the
[original three-phase run](03_curated_history.md#first-full-cohort-run).
Those runs have equivalent build scope through the original promotion
table. They are single runs at different points in the lab and do
not establish the individual effect of each tuning setting.

The rebuilt snapshot retained 107,493,893 shopper events and
5,089,479 order lines, with 1,884 Finance updates. The separate
verification application `local-1797338881885` compared the live and
scratch monthly totals, every event from February and March 2026,
every March 2026 order line, and all 74 promotion rows. All matched
on the compared columns. Snapshot IDs that name each report's source
tables differ because the two catalog namespaces have their own
commits.

Shopper-event preparation and publishing accounted for about 82% of the
full rebuild (`1,525 / 1,867.692`). Those events logged 19.95 GB of
shuffle reads and 8.16 GB of disk spill (decimal units), versus 28.47 GB
and 4.90 GB for the original event application. The tuned stage 10
spent 674.167 s reading 9,121,906,115 shuffle bytes and spilling
7,002,023,512 bytes to disk. Its 64 tasks had a median of 41.3325 s
and a maximum of 54.674 s. Stage 8 had a 0.303 s median and a 33.030 s
maximum over 611 tasks, with 1,157,060,102 bytes of disk spill.
All other tuned build phases logged zero disk spill. The dominant
reconciliation stage had spill across the stage and a relatively tight
task duration range. Investigate its per-partition workload and spill
cost before treating a single hot key as the main rebuild problem.

To repeat, use a new scratch namespace and container name, then compare
the rebuilt history with the live snapshot. The verification has its own
named container and `BENCHMARK` record. Exit code zero means it passed.
A mismatch logs the failed check and records a nonzero exit code. Keep
both records with the results.

```sh
BENCHMARK_CURATED_NAMESPACE=benchmark_curated_repeat \
  bash work/benchmarks/run_curated_benchmark.sh full lab5a-curated-repeat \
    --conf spark.lab5a.event_grouping=single_id --conf spark.sql.shuffle.partitions=64 \
    --conf spark.sql.files.maxPartitionBytes=67108864

BENCHMARK_CURATED_NAMESPACE=benchmark_curated_repeat \
  bash work/benchmarks/run_curated_benchmark.sh full-verify lab5a-curated-repeat-check
```

The verifier compares monthly counts and all promotion measures. It compares
full rows in spot checks covering February–March for events and March for
orders. Use `--event-window START END` and `--order-window START END` to change
those dates. Windows are UTC, with inclusive starts and exclusive ends.
Use `--reference-namespace` to choose the matching reference if needed.
For the full run, `BENCHMARK_EXPORT_ROOT` and `BENCHMARK_JOBS_DIR` override
the container paths. The development check defaults to `<COHORT>-dev-002`
and accepts a folder name through `BENCHMARK_DEV_DATASET`.

## Iceberg maintenance rehearsal

The run on 2026-12-15 used the shared 4 CPU / 6 GiB Spark service,
with each operation executed serially. It used the disposable
`lake.recovery_m6a.orders_fixture` table with 80 synthetic order
lines. Elapsed times below cover each maintenance action and its
checks inside the application. They exclude Spark startup and
apply only to the fixture.

| Operation | Measured result | Elapsed (s) | Spark application |
| --- | --- | ---: | --- |
| Rollback | Main restored to corrected snapshot `1254745247761797187` | 7.966 | `local-1797346832917` |
| Compaction | 8 active files to 1, 6,282 bytes to 924, exact 80-row match | 13.850 | `local-1797346887504` |
| Snapshot expiry | 4 snapshots to 3, 8 expired-version data files removed, both Finance tags retained | 36.618 | `local-1797346915698` |
| Interrupted-write orphan cleanup | 1 reviewed data file removed, repeat preview returned zero | 29.583 | `local-1797346787700` |

Active file bytes cover the current snapshot's data files. The 5,358-byte
drop after compaction does not include older files still needed by the
Finance tags. Expiry removed the versions and files that were eligible
under the test's explicit snapshot selection. The synthetic before and
after totals remained GHS 100 and GHS 80. The
[recovery runbook](../runbooks/recovery.md) describes scope and when to
preserve a version. The [interrupted-write post-mortem](../postmortems/01-interrupted-iceberg-write.md)
records the evidence from the stopped writer.

A read-only check on the full `cohort_1` catalog still found
GHS 2,731,858.69 before and GHS 2,394,819.13 after the Finance
corrections for `FS2603A`. The request-audit snapshot returned 1,889
distinct requests (1,884 applied and five unmatched). Maintenance
mutations were confined to the rehearsal.

## Fresh-volume submission check

The 2026-12-15 check created an isolated Compose project with empty
data and catalog volumes. It used the installed lab image and seeded
the new runtime volume with the installed Iceberg 1.11.0 jar after
matching its SHA-256 digest. The generator used `cohort_1` at 0.02.
This checked the documented pipeline entry points on a fresh catalog.
The full-cohort performance measurements remain in the earlier sections.

The fresh build verified 2,156,831 shopper events, 101,727 order lines,
and 74 promotion rows. Both evolution jobs verified the earlier table
snapshots and files. Finance applied 28 updates across 101,727 lines.
Application `local-1797348496654` then reran March and matched all
99,302 events, 4,520 order lines, and affected promotion measures
against the freshly built history. It kept 24 event files and 23
order files outside March and emitted this verified snapshot set.

| Curated output | Fresh March completion snapshot |
| --- | ---: |
| Shopper events | `4886249302457404449` |
| Order lines | `1915947316724183601` |
| Promotion performance | `1707949131478225434` |

The full-scale cohort figures used in [Nana's memo](07_nana_decision_memo.md)
were cross-checked separately against the
[verified promotion snapshot](03_curated_history.md#corrected-promotion-results-for-the-budget-review).

The maintenance inspector matched all three completion snapshot IDs.
On the fresh catalog, application `local-1797348696276` compacted
a disposable 80-row fixture from eight data files to one
(3,648 bytes to 579) and verified exact row equality. The planner
export from order snapshot `1915947316724183601` reproduced the saved
0.02-scale forecast replay across all nine campaigns.
[Planner replay method](05_flash_sale_planner.md#verification-and-limits)
