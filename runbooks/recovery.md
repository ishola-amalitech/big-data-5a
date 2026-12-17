# Recover the curated history

Use one writer at a time on the lab's Hadoop Iceberg catalog. Record the
cohort, input path, requested month, container name, Spark application ID,
and the last verified snapshot IDs for events, orders, and promotions.
Keep the named container and its logs until verification is complete.
Run commands from the repository root.

## Decide whether the run finished

Inspect the exit status and the full log. Docker exit 137 by itself means
SIGKILL. Check `oom=true` or an OOM event before attributing it to memory.

```sh
run=lab5a-march-repair
docker inspect --format 'status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}' "$run"
docker logs "$run"
```

Use the read-only inspection job to check the three tables' main references
and recent history. Compare them with the pre-run IDs. A table can have
committed even if its writer died before printing confirmation. A new main
snapshot proves that table committed. Declare the batch complete only when
the container exits successfully, all three outputs reconcile, and the
completion record (`MONTH_COMPLETED`) agrees with the three main references.
The promotion table should identify the correct event and order snapshots for refreshed
promotions. Unaffected promotions can retain their original provenance.

```sh
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/history_maintenance.py \
  inspect --namespace curated
```

If the tables disagree with the run record, pause downstream publication.
Readers can use the last verified set of snapshot IDs with `VERSION AS OF`
while the operator investigates. Check provenance before using a set of
snapshots together. Attach the incident timeline to the evidence.

## Retry one month

Resolve the cause, confirm the original input and cohort, and confirm the
prior writer has stopped. Run the scoped repair under a new container name.
The repair writes only the requested month in the two history tables,
verifies other months' files, applies the relevant Finance corrections, and
refreshes the promotions whose sale or comparison period uses the month.

```sh
docker compose run -T --no-deps --name lab5a-march-repair-retry \
  --entrypoint spark-submit spark /home/jovyan/work/jobs/rebuild_month.py \
  /home/jovyan/data/history --namespace curated --month 2026-03
```

Use `--verify-against-current` when the starting snapshot is an established
reference for the same input. When the current rows might be wrong, compare
the recovered month to the pinned known-good snapshot or an independently
verified clean rebuild. Compare complete rows, including multiplicities,
and check all affected promotion results. Save outside-month file checks
and the three completion snapshot IDs.

For an unsupported export, read the reported path and observed schema,
verify the new column's meaning and type against the supported schemas, and
obtain a corrected delivery from its owner. Keep the original delivery
intact. If the new shape is valid, add an explicit reader variant and
verify it on a disposable copy before accepting it. Run the same checks
after retrying.

## Roll back a table

Pass the fully qualified table name, including `lake`, to Iceberg procedures.
The interrupted-write rehearsal found that a short name could emit a misleading
catalog lookup error before resolution. [Rehearsal notes](../postmortems/01-interrupted-iceberg-write.md#recovery-and-follow-up-actions-completed)

First inspect `refs` and `history`. Use a verified ancestor of the current
main snapshot. Where a failed batch touched multiple tables, choose a
coherent verified snapshot set and restore every affected table before
resuming downstream publication. Verify each new main reference and
reconcile affected results after the rollback.

```sql
SELECT * FROM lake.curated.order_lines.refs;
SELECT * FROM lake.curated.order_lines.history ORDER BY made_current_at DESC;
CALL lake.system.rollback_to_snapshot('lake.curated.order_lines', <known_good_snapshot_id>);
SELECT * FROM lake.curated.order_lines.refs WHERE name = 'main';
```

The job exposes the same rollback on a disposable table with
`rollback --namespace recovery_<name> --table <table> --snapshot-id <id>`.
Perform direct SQL against the live table only when restoring an agreed
snapshot set. Keep the incident snapshots until the investigation closes.
[Iceberg rollback procedure](https://iceberg.apache.org/docs/1.11.0/spark-procedures/#rollback_to_snapshot)

## Maintain tables safely

- **Compact.** Measure current file count, bytes, and rows. Run `compact`
  from the inspection job with `--namespace recovery_<name> --table <table>`.
  Check that rows and multiplicities match and record the file count and
  bytes after the rewrite. The same checked compaction is available for
  `--namespace curated` in an agreed single-writer window.
- **Expire snapshots.** Create tags for Finance's before and after
  snapshots, the last verified recovery set, and snapshots referenced by
  reports and audit evidence still in use. Check each pinned ID via
  `VERSION AS OF` before and after expiry. The rehearsal expires only
  named unprotected snapshot IDs. The live retention window requires an
  agreed audit and recovery policy before enabling expiry there.
- **Remove orphans.** Confirm the failed writer has stopped. Dry-run the
  action at the affected table's data directory, inspect the candidates,
  and use a cutoff older than any active writer or retry. Retain the usual
  three-day safety interval for operational cleanup. The disposable
  rehearsal kept that cutoff and backdated the known scratch file after
  the writer had stopped and the main snapshot was verified.
  Check that deletion removed the reviewed candidates and that current and
  pinned snapshots still read. Keep per-file lists private.

The maintenance job uses Iceberg's table-scoped actions. Run its help for
arguments. The rehearsal uses disposable locations for all mutations.
[Iceberg maintenance procedures](https://iceberg.apache.org/docs/1.11.0/spark-procedures/)

### Pin the audit versions before any future live cleanup

Start with the order, report, and request-audit snapshots in the
[Finance evidence](../docs/04_iceberg_evolution.md#full-cohort-evidence).
The order and report tables each have a before and an after version.
Include source event and order snapshot IDs named in each retained
report and the last verified recovery set. Use the report's own
provenance columns to find those IDs.

For example, these are the published order-line audit versions from the
full-cohort run. Confirm that the IDs are readable first. After creating
the tags, check the expected tag-to-ID mapping in `refs`.

```sql
ALTER TABLE lake.curated.order_lines
  CREATE TAG finance_before AS OF VERSION 8570425457149446590;
ALTER TABLE lake.curated.order_lines
  CREATE TAG finance_after AS OF VERSION 4006343571413747813;
SELECT name, snapshot_id, max_ref_age_ms
FROM lake.curated.order_lines.refs
WHERE name IN ('finance_before', 'finance_after');
```

Repeat for the required event, promotion, and Finance audit snapshots
before approving any affected table for cleanup. Review tag retention
and the consumer's recovery window together. Table maintenance can
keep the usual current snapshot while older report provenance becomes
unreadable if those dependent versions are omitted.

### Reproduce the disposable rehearsal

Run the [rehearsal launcher](../work/benchmarks/run_recovery_drills.sh)
with a fresh namespace. It stops only the named synthetic writer and
keeps the observed file list and full logs in a restricted, Git-ignored
directory under `work/data/recovery/`. The orphan apply step requires
the digest of the fresh preview and verifies a second preview is empty.
To avoid a three-day wait, the launcher backdates only the newly
written scratch files after the stopped writer's snapshot check.
Leave file timestamps untouched during a real incident.

```sh
bash work/benchmarks/run_recovery_drills.sh recovery_rehearsal_repeat
```

### Operate individual maintenance steps

Use the disposable namespace from the rehearsal. Set `SNAPSHOT_ID`
to an eligible untagged version from the inspection, and set
`ORPHAN_DIGEST` to the fresh preview digest after you review its
candidate count and affected directory.

```sh
namespace=recovery_rehearsal_repeat
maintain() {
  docker compose exec -T spark spark-submit /home/jovyan/work/jobs/history_maintenance.py \
    "$@" --namespace "$namespace" --table orders_fixture
}

maintain inspect
maintain compact
maintain expire --snapshot-id "${SNAPSHOT_ID:?set the eligible snapshot ID}"
maintain orphans
maintain orphans --apply-digest "${ORPHAN_DIGEST:?set the reviewed preview digest}"
```

Use `compact` and `inspect` for the live namespace with an explicit
history table name. The expiry, rollback and orphan commands shown
here are scoped to the disposable rehearsal. The live rollback
procedure is documented above.

### Rehearsal findings

The stopped writer left one complete data file with no new Iceberg
snapshot. An operator therefore needs both the snapshot check and
the orphan preview. The unsupported `product_id` type left all three
main references unchanged and emitted no `MONTH_COMPLETED` line.
After the retry, checking only the promotion count could have missed
incorrect input versions. The independent check also verified that
all refreshed promotions refer to both repaired snapshots.

See the [interrupted write](../postmortems/01-interrupted-iceberg-write.md)
and [unsupported schema](../postmortems/02-unsupported-clickstream-schema.md)
post-mortems for the measured results.
