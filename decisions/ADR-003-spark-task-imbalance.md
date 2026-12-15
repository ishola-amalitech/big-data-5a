# ADR-003: Tune Spark using stage and task measurements

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data platform lead

## Context

In the equivalent raw report, the slowest event-side task took about
24 times the median at current volume and 33 times at triple volume.
Both runs reported zero spill. A separate stage spent time on
9,199 mostly short file-discovery tasks at current volume. The full
curated rebuild showed a different pattern, with about 7.0 GB of
disk spill in its slowest tuned stage and a 41.3 s median versus a
54.7 s maximum. [Raw Spark task evidence](../docs/01_runtime_report.md#spark-task-evidence-for-the-equivalent-promotion-query)
· [Full-cohort tuning evidence](../docs/01_runtime_report.md#execution-tuning-and-rebuild-targets)

## Decision

Keep Adaptive Query Execution enabled by default and diagnose slow
stages before changing partition counts, joins, or grouping. Compare
exact results and elapsed time at 4 CPUs / 6 GiB before making any
tuning change the default.

## Alternatives considered

### Alternative A: Adopt the tested 64-partition configuration globally

- **How it would work:** Group events once by ID and use 64 shuffle
  partitions with the tested input settings.
- **Why it is attractive:** The development test reduced shuffle
  volume, and the tuned full event build saved about 13 s.
- **Why rejected:** Full-event disk spill rose from 4.90 GB to 8.16 GB,
  and the apparent March improvement did not repeat. Turning off
  adaptive execution helped one development pair amid timing variation.

### Alternative B: Split hot keys by hand

- **How it would work:** Distribute rows from a heavy key across several
  partitions, then combine its partial totals.
- **Why it is attractive:** It can help when one large key repeatedly
  dominates a critical stage.
- **Why rejected:** Task duration alone does not establish that a hot
  key caused the delay. The extra merge introduces a double-counting
  risk and requires evidence from partition sizes and key frequencies.

### Alternative C: Force larger joins to broadcast

- **How it would work:** Copy more lookup data into every executor
  to avoid a shuffle on those joins.
- **Why it is attractive:** It works for the small catalogue and
  promotion calendar already used by the pipeline.
- **Why rejected:** Larger broadcasts add memory pressure, while the
  observed problems include file discovery and reconciliation spill.

## Consequences

- **What this buys:** The team can distinguish many short file tasks,
  unusually large partitions, and spill before choosing a remedy.
- **What this costs:** Each change needs comparable runs and exact
  reconciliation. Retain the previous settings when a change raises
  peak pressure, worsens elapsed time, or changes results.
- **What it costs the client if I am wrong:** Tuning for a transient
  slowdown can lengthen normal runs or add maintenance complexity.
  Overlooking a recurring bottleneck can prolong missed deadlines.
- **What would make me revisit this:** When a critical stage has at least
  20 tasks and the slowest takes at least three times the median,
  compare input bytes, shuffle, and spill across tasks. Check key
  frequencies if large partitions recur. Prioritize partition size
  and spill in the full event rebuild while it misses 20 minutes
  and the default March run misses three minutes.

## What this survives

The diagnosis distinguishes long tasks with zero spill in the report
from the spill-heavy full history build. The development gains were
tested against the full cohort, including a standalone tuned March
repeat. Keep the tested options available while the default remains
the reference for repeatable comparisons.
