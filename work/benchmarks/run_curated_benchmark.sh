#!/usr/bin/env bash
# Measure a pinned Spark job or a staged full rebuild in a new container.
set -euo pipefail

if [[ $# -lt 2 || ! $2 =~ ^[a-z][a-z0-9_-]*$ ]]; then
  printf 'Usage: %s {full|month|month-verify|development-verify|layout} RUN_NAME [SPARK_OPTIONS]\n' "$0" >&2
  exit 2
fi
mode=$1
run_name=$2
shift 2
if [[ $mode == full ]]; then
  # Build a second copy of the history. The existing curated tables remain
  # available for the exact comparison and independent promotion queries.
  namespace=${BENCHMARK_CURATED_NAMESPACE:-benchmark_curated}
  if [[ ! $namespace =~ ^benchmark_curated(_[a-z0-9_]+)?$ ]]; then
    printf 'Use BENCHMARK_CURATED_NAMESPACE=benchmark_curated_<name>.\n' >&2
    exit 2
  fi
  docker compose run -T --no-deps --name "$run_name" \
    -e "BENCHMARK_CURATED_NAMESPACE=$namespace" --entrypoint /bin/bash spark -ec '
    target=/home/jovyan/lake/warehouse/$BENCHMARK_CURATED_NAMESPACE
    if [[ -e $target ]]; then
      printf "Benchmark namespace already exists: %s\n" "$BENCHMARK_CURATED_NAMESPACE" >&2
      exit 2
    fi
    exec python /home/jovyan/work/benchmarks/measure_command.py \
      /bin/bash /home/jovyan/work/benchmarks/run_full_benchmark_inside.sh "$@"
  ' bash "$@"
elif [[ $mode == layout ]]; then
  namespace="benchmark_layout_${run_name//-/_}"
  docker compose run -T --no-deps --name "$run_name" --entrypoint python spark \
    /home/jovyan/work/benchmarks/measure_command.py spark-submit "$@" \
    /home/jovyan/work/jobs/benchmark_recent_layout.py --namespace "$namespace"
elif [[ $mode == month || $mode == month-verify || $mode == development-verify ]]; then
  namespace=curated
  dataset=history
  checks=()
  if [[ $mode != month ]]; then
    checks+=(--verify-against-current)
  fi
  if [[ $mode == development-verify ]]; then
    namespace=development
    dataset=cohort_1-dev-002
  fi
  docker compose run -T --no-deps --name "$run_name" --entrypoint python spark \
    /home/jovyan/work/benchmarks/measure_command.py spark-submit "$@" \
    /home/jovyan/work/jobs/rebuild_month.py "/home/jovyan/data/$dataset" \
    --namespace "$namespace" --month 2026-03 "${checks[@]}"
else
  printf 'Unknown benchmark mode %s.\n' "$mode" >&2
  exit 2
fi
