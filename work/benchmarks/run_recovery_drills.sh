#!/usr/bin/env bash
# Run only against a fresh recovery namespace. Keep logs private and save
# the JSON evidence and timestamps for the post-mortems.
set -euo pipefail
umask 077

namespace=${1:-}
if [[ ! $namespace =~ ^recovery_[a-z0-9_]+$ ]]; then
  printf 'Usage: %s recovery_<fresh_name>\n' "$0" >&2
  exit 2
fi
out="work/data/recovery/$namespace"
mkdir -p "$(dirname "$out")"
mkdir -m 700 "$out"
jobs=/home/jovyan/work/jobs
root="/home/jovyan/lake/recovery-fixtures/$namespace"
files="/home/jovyan/lake/warehouse/$namespace/orders_fixture/data"
interrupted="lab5a-$namespace-interrupted"
changing="lab5a-$namespace-schema"
retry="lab5a-$namespace-retry"

log() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$out/timeline.log"; }
spark() {
  local entrypoint=$1
  shift
  docker compose exec -T spark spark-submit "$jobs/$entrypoint" "$@"
}
drill() { spark recovery_drill.py "$1" --namespace "$namespace"; }
maintain() {
  local action=$1
  shift
  spark history_maintenance.py "$action" --namespace "$namespace" --table orders_fixture "$@"
}

log 'Preparing the disposable copies'
drill setup > "$out/setup.log" 2>&1
docker compose exec -T spark python -c '
import json, sys
from pathlib import Path
stock, data = map(Path, sys.argv[1:])
(stock / "files_before.json").write_text(json.dumps(sorted(p.name for p in data.glob("*.parquet"))))
' "$root" "$files"

log 'Starting an isolated writer'
docker compose run -d --no-deps --name "$interrupted" --entrypoint spark-submit spark \
  "$jobs/recovery_drill.py" interruptible-write --namespace "$namespace" > "$out/start-writer.log" 2>&1
# Wait for a new, nonempty data file with a finished Parquet footer. The
# slow sibling tasks keep the overwrite from committing during this window.
found=false
for (( poll=0; poll<45; poll++ )); do
  if docker compose exec -T spark python -c '
import json, sys
from pathlib import Path
stock, data = map(Path, sys.argv[1:])
before = set(json.loads((stock / "files_before.json").read_text()))
completed = []
for path in data.glob("*.parquet"):
    if path.name not in before and path.stat().st_size > 8:
        with path.open("rb") as stream:
            stream.seek(-4, 2)
            if stream.read() == b"PAR1":
                completed.append(path)
print(f"completed_uncommitted_candidates={len(completed)}")
raise SystemExit(not completed)
' "$root" "$files" > "$out/file-watch.log" 2>&1; then
    found=true
    break
  fi
  if [[ $(docker inspect --format '{{.State.Running}}' "$interrupted") != true ]]; then break; fi
  sleep 3
done
if [[ $found != true ]]; then
  if [[ $(docker inspect --format '{{.State.Running}}' "$interrupted") == true ]]; then
    docker kill --signal KILL "$interrupted" >> "$out/start-writer.log"
  fi
  docker logs "$interrupted" > "$out/interrupted-writer.log" 2>&1
  printf 'Could not confirm a completed data file before the commit barrier.\n' >&2
  exit 1
fi

docker kill --signal KILL "$interrupted" >> "$out/start-writer.log"
docker inspect --format 'status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}' \
  "$interrupted" | tee "$out/interrupted-status.log"
docker logs "$interrupted" > "$out/interrupted-writer.log" 2>&1
log 'Writer stopped after completing a file; checking Iceberg visibility'
maintain inspect > "$out/interrupted-history.log" 2>&1
drill interrupted > "$out/interrupted-visibility.log" 2>&1
drill age-orphans > "$out/aged.log" 2>&1
maintain orphans > "$out/preview.log" 2>&1
digest=$(python3 - "$out/preview.log" <<'PY'
import json, sys
from pathlib import Path
for line in Path(sys.argv[1]).read_text().splitlines():
    if line.startswith("RECOVERY "):
        data = json.loads(line.removeprefix("RECOVERY "))
        if data["action"] == "orphans_preview" and data["count"] > 0:
            print(data["digest"])
            break
else:
    raise SystemExit("No reviewed orphan candidate")
PY
)
maintain orphans --apply-digest "$digest" > "$out/cleanup.log" 2>&1
log 'Orphan cleanup complete; rehearsing rollback and compaction'
read -r after original_current < <(docker compose exec -T spark python -c '
import json, sys
from pathlib import Path
s = json.loads(Path(sys.argv[1]).read_text())
print(s["after"], s["current"])
' "$root/start.json")
maintain rollback --snapshot-id "$after" > "$out/rollback.log" 2>&1
maintain compact > "$out/compact.log" 2>&1
maintain expire --snapshot-id "$original_current" > "$out/expire.log" 2>&1
drill audit-final > "$out/protected-audit.log" 2>&1

log 'Dropping an unsupported schema into the disposable export'
set +e
docker compose run -T --no-deps --name "$changing" --entrypoint spark-submit spark \
  "$jobs/rebuild_month.py" "$root/changed" --namespace "$namespace" --month 2026-03 \
  > "$out/schema-failure.log" 2>&1
code=$?
set -e
if [[ $code == 0 ]] || ! rg -q 'Unsupported clickstream schema' "$out/schema-failure.log" ||
   rg -q '^MONTH_COMPLETED ' "$out/schema-failure.log"; then
  printf 'The changed export did not fail with the expected schema error.\n' >&2
  exit 1
fi
log "Schema rejection exit $code; checking all three snapshots"
drill schema-check > "$out/schema-visibility.log" 2>&1
log 'Rebuilding March from the verified development export'
docker compose run -T --no-deps --name "$retry" --entrypoint spark-submit spark \
  "$jobs/rebuild_month.py" /home/jovyan/data/cohort_1-dev-002 \
  --namespace "$namespace" --month 2026-03 --verify-against-current > "$out/retry.log" 2>&1
rg '^MONTH_COMPLETED ' "$out/retry.log"
drill month-check > "$out/recovered.log" 2>&1
log 'Both rehearsals and maintenance checks passed'
