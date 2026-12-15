# ADR-001: Use DuckDB for the promotion workload on one machine

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Analytics engineering lead

## Context

Adwoa's Pandas script ran out of memory at 3% of the assigned
`cohort_1` history on the 2 GiB laptop profile. Nana needed to know
whether the report required a cluster at current and triple volume.
The audited history also has separate full-rebuild and monthly-repair
deadlines. [Pandas baseline](../docs/01_runtime_report.md#pandas-baseline-with-cohort_1)

## Decision

Use DuckDB on one machine for the measured promotion workload and
defer a cluster purchase. Keep Spark and Iceberg for curated history,
Finance corrections, audit snapshots, and the Module 5B read interface.

## Alternatives considered

### Alternative A: Keep the supplied Pandas report

- **How it would work:** Run Adwoa's existing script against each export.
- **Why it is attractive:** It preserves the analyst's workflow with
  minimal migration effort.
- **Why rejected:** The 2 GiB profile completed at 2% scale and ran
  out of memory at 3% and 5%.

### Alternative B: Use Spark for the report and add computing capacity

- **How it would work:** Run the matching Spark query on a larger
  machine or a cluster, with a separate trial for the audited rebuild.
- **Why it is attractive:** More computing capacity could address the
  rebuild and repair deadlines if resource pressure is the bottleneck.
- **Why rejected:** The report already completed on the existing laptop
  at both tested volumes. A cluster's effect on the audited jobs still
  requires its own comparison.

### Alternative C: Move the whole pipeline to DuckDB

- **How it would work:** Move the report, curated writes, correction
  processing, and audit operations to the same engine.
- **Why it is attractive:** The team would have one main engine to
  operate and maintain.
- **Why rejected:** This benchmark verifies the raw report. Moving the
  pipeline would require separate verification of Iceberg publishing,
  exact monthly repair, and the Module 5B read contract.

## Consequences

- **What this buys:** The same 74 promotion rows reconciled at current
  and triple volume. At 4 CPUs / 6 GiB, DuckDB took 17.728 s and 37.004 s,
  and Spark took 115.872 s and 188.896 s. At 2 CPUs / 2 GiB, DuckDB took
  21.676 s and 63.620 s and finished both runs. [Workload results](../docs/06_benchmark_workload.md#measured-promotion-workloads)
- **What this costs:** The team maintains two paths. The audit rebuild
  took 31 min 8 s against a 20-minute target. March took 4 min 15 s
  with default settings and 8 min 35 s on the standalone tuned run,
  both above the three-minute target. The earlier tuned estimate
  did not hold. [Operational timings](../docs/01_runtime_report.md#execution-tuning-and-rebuild-targets)
- **What it costs the client if I am wrong:** Deferring capacity can
  leave the audited history unavailable for longer than agreed.
  Buying capacity before isolating the bottleneck can add spend
  without making the required jobs faster.
- **What would make me revisit this:** Repeat the laptop test with
  production-like growth and file sizes. If it fails or misses the
  business deadline, use the measured 4 CPU / 6 GiB profile while
  investigating. Reassess capacity separately if repeatable tuning
  leaves the audited rebuild or repair above its target.

## What this survives

The report matched at both tested volumes, including triple volume on
the laptop at its memory cap with zero OOM kills. The triple test
repeats the existing data mix. The decision covers that workload and
leaves changes in real file sizes, data mix, and audit deadlines as
explicit triggers for another test.
