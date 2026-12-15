# ADR 002 · Keep existing files in the last 90 days

| Field | Value |
| --- | --- |
| Status | Accepted for the lab |
| Date | 2026-12-15 |
| Decision owner | Data platform lead |

Keep day-and-category partitioning for new writes to the curated event
and order tables. Keep existing monthly files readable under their
original spec. Avoid a preemptive rewrite of both tables for the most
recent 90 days. Use the existing Zstandard compression and default
writer target for ordinary writes.

## Evidence

On the full `cohort_1` history, the daily Zstandard order layout made
Adwoa's broad 90-day query slower, from 4.468 s to 6.496 s. It cut
the seven-day Fashion order lookup from 0.881 s to 0.434 s. The
representative single-day Fashion event lookup fell from 1.064 s to
0.355 s. Rewriting its 90-day input slice took 82.573 s. All variants
matched the relevant control results. Each query ran once in a fixed
order, so repeat the promising cases under the actual Module 5B read
pattern before relying on the size of the gain. [Layout evidence](../docs/01_runtime_report.md#should-we-rewrite-the-last-90-days)

## Alternatives and fallback

A 90-day rewrite of both tables helps selective category lookups. It
adds files and maintenance work, and none of the measured variants
helped Adwoa's broad query. Small Zstandard files amplified that cost
in the test. Daily Snappy wrote faster and used more space. Keep all
three variants as experiments.

If repeated narrow event lookups miss the latency agreed for Module 5B,
repeat the paired control and daily-layout experiment with that query.
As a starting estimate, saving 0.709 s per request would offset 82.573 s
of one-time preparation after about 117 equivalent sequential lookups
(`ceil(82.573 / 0.709)`). That calculation assumes the observed saving
holds and excludes storage, ongoing rewrites and audit retention.
Compare cumulative savings with those costs before publishing a targeted
rewrite. Keep the pre-rewrite snapshot available for audit and recovery.

If narrow queries become dominant, the existing files can add avoidable
latency. An unnecessary rewrite would add files and maintenance work
while slowing the broad query observed here.
