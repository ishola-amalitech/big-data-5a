# ADR-002: Keep existing files and partition new writes by day and category

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Data platform lead

## Context

Adwoa typically queries the last 90 days by day and category. Module 5B
may also need narrower event lookups. The existing monthly files
already hold the history. We tested whether rewriting the recent
slice would help both access patterns.

## Decision

Keep existing monthly files under their original partition spec and
use day-and-category partitioning for new event and order writes.
Keep Zstandard and the 512 MiB writer target for ordinary writes.

## Alternatives considered

### Alternative A: Rewrite both tables' last 90 days with daily Zstandard

- **How it would work:** Rewrite the recent slice of both tables into
  day-and-category partitions using the standard file target.
- **Why it is attractive:** The seven-day Fashion order lookup fell
  from 0.881 s to 0.434 s, and the single-day Fashion event lookup fell
  from 1.064 s to 0.355 s.
- **Why rejected:** The broad order query rose from 4.468 s to 6.496 s.
  The event rewrite alone took 82.573 s in the full-cohort slice.

### Alternative B: Use a 16 KiB target for the daily order rewrite

- **How it would work:** Keep day-and-category partitioning and
  Zstandard with a much smaller writer target.
- **Why it is attractive:** Small files can make highly selective
  reads cheaper when the data can be pruned.
- **Why rejected:** The test wrote 904 files and the broad query took
  8.641 s. The narrow Fashion query took 0.473 s, slower than with
  the 512 MiB target.

### Alternative C: Use Snappy for the daily order rewrite

- **How it would work:** Keep the daily spec and standard writer
  target and change the compression codec.
- **Why it is attractive:** Snappy wrote the 360 files in 6.126 s,
  compared with 12.166 s for daily Zstandard, and the narrow Fashion
  query took 0.326 s.
- **Why rejected:** It used about 35.1% more stored bytes than daily
  Zstandard, and the broad query still took 4.771 s against the
  existing layout's 4.468 s. [Layout timings, file sizes, and scan bytes](../docs/01_runtime_report.md#should-we-rewrite-the-last-90-days)

## Consequences

- **What this buys:** Adwoa keeps the faster observed broad query,
  with no rewrite needed for the existing files.
- **What this costs:** Narrow searches over old monthly files can
  take longer. A 512 MiB writer target still produces smaller files
  when a day-and-category partition holds little data.
- **What it costs the client if I am wrong:** If narrow requests
  dominate, consumers can experience avoidable latency. An unnecessary
  rewrite would add maintenance work and files while slowing the
  measured broad query.
- **What would make me revisit this:** If repeated Module 5B event
  lookups miss their agreed latency, repeat the paired test under its
  actual read pattern. At the observed 0.709 s saving per request,
  the 82.573 s preparation cost breaks even after about 117 sequential
  lookups, before ongoing storage, rewrites, and audit retention.
  Keep the earlier snapshot available for any targeted rewrite.

## What this survives

Every measured layout returned the same control results. The test
covered an all-category 90-day order query, a seven-day Fashion order
lookup, and a single-day Fashion event lookup. Each query ran once
in fixed order, so the measured gains are a basis for another test
when the read pattern changes.
