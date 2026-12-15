# ADR 001 · Use DuckDB for the raw promotion workload on one machine

| Field | Value |
| --- | --- |
| Status | Accepted for the lab |
| Date | 2026-12-15 |
| Decision owner | Analytics engineering lead |

Use DuckDB as the single-machine option for the measured promotion
workload. Use the existing Spark and Iceberg pipeline for the audited
history, Finance corrections, snapshot comparisons, and the Module 5B
read interface. Defer a cluster purchase while measuring and tuning
the operational pipeline on the pinned lab machine.

## Evidence

The same 74 promotion rows reconciled between Spark and DuckDB. At
4 CPUs and 6 GiB, DuckDB used 17.728 s at current volume and 37.004 s
at triple volume, compared with Spark's 115.872 s and 188.896 s.
With 2 CPUs and 2 GiB, DuckDB finished in 21.676 s and 63.620 s.
The triple laptop run reached its memory cap with zero OOM kills.
These are single measurements of Adwoa's raw report rules.
[Workload results](../docs/06_benchmark_workload.md#measured-promotion-workloads)

The operational pipeline has its own targets. The latest full rebuild
through Finance took 31 min 8 s against a 20-minute target. The
full-cohort March rerun took 4 min 15 s with default settings against
a three-minute target. The standalone tuned March rerun took 8 min
35 s. The earlier tuned run indicated a faster estimate after
subtracting verification time, and that gain did not repeat. The rebuild also processes shopper
events, publishes audited tables, and applies Finance corrections. [Operational timings](../docs/01_runtime_report.md#execution-tuning-and-rebuild-targets)

## Alternatives and fallback

Running the supplied Pandas script preserves the original analyst
workflow. The smallest tested OOM was at 3% of history under the
laptop profile. A larger machine or cluster would increase the
available resources. Its cost requires evidence from rebuilds and
targeted corrections, including work at a representative growth
volume. Moving the whole pipeline to DuckDB would require separate
verification of Iceberg publishing, exact monthly repair, and the
Module 5B read contract.

Repeat the laptop workload with production-like growth and file
shape before committing to its triple-volume headroom. If the
laptop run fails or breaches the business deadline, rerun at the
measured 4 CPU / 6 GiB limit while investigating the resource
bottleneck. Reassess infrastructure after comparing tuned full
and monthly rebuild timings with their targets. Buying capacity too early
would add cost before we know which work benefits from it. Waiting too
long would leave the repair deadlines unresolved.
