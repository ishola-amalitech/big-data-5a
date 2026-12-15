# ADR 003 · Tune Spark using stage and task measurements

| Field | Value |
| --- | --- |
| Status | Accepted for the lab |
| Date | 2026-12-15 |
| Decision owner | Data platform lead |

Use the Spark history server to diagnose slow stages before changing
partition counts or the shape of a join. Keep Adaptive Query Execution
enabled in the standard lab configuration. Evaluate tuning per workload
at the supplied 4 CPU and 6 GiB limit. Require exact output verification
before rolling a setting or event grouping change into the normal jobs.

## Detection and response

- Start with the stages on the slow job's critical path. If the slowest
  task takes at least three times the median across at least 20 tasks,
  compare its input size, shuffle read, spill, and timing with other
  tasks in that stage. Use this as a triage threshold. It is a local
  rule of thumb for investigation.
- Look for long task times paired with disproportionate input or
  shuffle bytes. If they recur, inspect aggregate key frequencies and
  partition sizes. Then test adaptive handling where the query supports
  it, or change partitioning for that operation.
- If many small tasks or file discovery dominate, measure the cost of
  processing the same query with fewer tasks or fewer files. If spill
  coincides with slow tasks, compare partition sizes and check the cap
  before making each remaining task larger.
- Retain the previous settings if a change fails reconciliation, raises
  peak pressure, or worsens comparable elapsed times. Before rollout,
  compare against the under-20-minute full rebuild and under-three-minute
  March repair on the full export.

## Evidence and alternatives

The equivalent raw report's main event-side scan had one task at
about 24 times the median at current volume and 33 times at triple
volume. Both apps reported zero spill. At current volume a separate
Parquet stage ran 9,199 mostly short tasks. Treat the uneven event
durations and file-discovery cost as separate things to investigate.
A duration ratio by itself cannot justify splitting a business key.
[Raw report stage evidence](../docs/01_runtime_report.md#spark-task-evidence-for-the-equivalent-promotion-query)

A 64-partition configuration with one grouping by event ID reduced
shuffle volume in the development repair. Turning AQE off was faster
in one development pair, among runs with visible timing variation.
At full volume, the tuned event build saved about 13 seconds compared
with the original event build and spilled 8.16 GB to disk versus
4.90 GB. The slowest tuned stage had a 41.3 s median, a 54.7 s
maximum, and about 7.0 GB of disk spill. Keep the tuning optional
and focus the next experiment on event partition size and spill.
Broadcasting a small lookup fits the current catalogue and promotion
calendar. Forcing broadcast of a larger table increases memory pressure.
Splitting a hot key manually would add recombination logic and a risk
of double counting. Investigate that option once key-level evidence
shows a dominant group. [Tuning evidence](../docs/01_runtime_report.md#execution-tuning-and-rebuild-targets)

If the threshold triggers on a transient slowdown, tuning can add complexity
and make normal runs slower. Reproduce the task pattern under comparable
conditions before changing the defaults.
