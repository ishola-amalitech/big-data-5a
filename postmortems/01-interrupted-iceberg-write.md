# Interrupted Iceberg write rehearsal

| Field | Value |
| --- | --- |
| Date | 2026-12-15 UTC |
| Environment | `cohort_1` development history and synthetic order fixture in `lake.recovery_m6a` |
| Incident owner | Data platform operator |

## Impact

The disposable order fixture had 80 rows and GHS 80 of corrected
revenue when an overwrite was stopped. Adwoa's equivalent reader
still saw those same 80 rows and the corrected total. The uncommitted
write did not affect the current table. The GHS 100 before-correction
value and GHS 80 after-correction value also remained readable from
their two tagged versions. The live promotion figures were outside
the rehearsal scope.

## Timeline and detection

| UTC | Event |
| --- | --- |
| 14:56:25 | Began preparing the disposable history and audit fixture. |
| 14:57:44 | Started a named container for the overwrite. One task could finish while the other write tasks waited. |
| 14:58:13 | Confirmed a new nonempty Parquet file with its closing footer, then sent SIGKILL to the writer container. |

Docker recorded exit 137 and `oom=false`. Iceberg's `history` and `refs`
showed three committed snapshots with the original main ID
`8224176767846512420`. The killed writer did not add a snapshot.
The follow-up read compared every visible row with the tagged
corrected version. The one new file existed on disk outside the
published version. Visibility evidence is in Spark applications
`local-1797346701155` and `local-1797346722341`.

## Runbook assessment and contributing factors

Checking both writer status and table metadata established whether
the overwrite had committed. The plain exit code could have looked
like an out-of-memory failure without the separate Docker OOM flag.
Inspecting the affected data directory established that a completed
file could remain even while Iceberg reported a clean current
snapshot. The synthetic task barrier made the incident reproducible.
A genuine pipeline incident could also occur after one table had
committed, so the runbook requires checking all three references.

## Recovery and follow-up actions completed

At 15:00:24 UTC the cleanup finished. It deleted the one orphan
identified by dry run and a second preview found zero remaining
candidates. The rehearsal backdated the known scratch file after
confirming the writer had stopped to exercise the standard three-day
cutoff. The short procedure table name emitted a misleading catalog
lookup error before Iceberg fell back to resolving it. The command and
runbook now use the fully qualified name.

The operator then restored the known corrected snapshot
`1254745247761797187` and checked main explicitly. Compaction replaced
eight active files with one while preserving the exact rows. Expiry
removed the untagged version that had been current during the incident,
after switching main to the verified compaction snapshot. The
before- and after-correction tags remained readable. Maintenance
results are recorded in the [runtime report](../docs/01_runtime_report.md#iceberg-maintenance-rehearsal).
