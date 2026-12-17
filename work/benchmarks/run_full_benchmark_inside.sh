#!/usr/bin/env bash
# The outer runner supplies the standard Spark runtime and cgroup limits.
set -euo pipefail

namespace=${BENCHMARK_CURATED_NAMESPACE:-benchmark_curated}
if [[ ! $namespace =~ ^benchmark_curated(_[a-z0-9_]+)?$ ]]; then
  printf 'Choose a disposable benchmark_curated namespace.\n' >&2
  exit 2
fi
root=${BENCHMARK_EXPORT_ROOT:-/home/jovyan/data/history}
jobs=${BENCHMARK_JOBS_DIR:-/home/jovyan/work/jobs}
options=("$@")

phase() {
  local job=$1
  shift
  local started=$SECONDS
  spark-submit "${options[@]}" "$jobs/$job.py" "$@" --namespace "$namespace"
  printf 'CURATED_PHASE %s %s\n' "$job" "$((SECONDS - started))"
}

# Each phase depends on the previous commit. Order lines read shopper events
# for clock evidence, and the report joins the two curated outputs. Evolve the
# committed tables before Finance applies replacements and refreshes the report.
# A failed spark-submit exits the script through errexit before the next phase.
phase build_shopper_events "$root"
phase build_order_lines "$root"
phase build_promotion_report "$root"
phase evolve_order_schema
phase evolve_partition_layout
phase apply_finance_corrections "$root"
