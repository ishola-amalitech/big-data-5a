#!/usr/bin/env bash
# Measure a pinned Spark job or a staged full rebuild in a new container.
set -euo pipefail

if [[ $# -lt 2 || ! $2 =~ ^[a-z][a-z0-9_-]*$ ]]; then
  printf 'Usage: %s {full|full-verify|month|month-verify|development-verify|layout} RUN_NAME [OPTIONS]\n' "$0" >&2
  exit 2
fi
mode=$1
run_name=$2
shift 2
if [[ $mode == full || $mode == full-verify ]]; then
  # Build a second copy of the history. The existing curated tables remain
  # available for the exact comparison and independent promotion queries.
  namespace=${BENCHMARK_CURATED_NAMESPACE:-benchmark_curated}
  if [[ ! $namespace =~ ^benchmark_curated(_[a-z0-9_]+)?$ ]]; then
    printf 'Use BENCHMARK_CURATED_NAMESPACE=benchmark_curated_<name>.\n' >&2
    exit 2
  fi
fi
if [[ $mode == full ]]; then
  docker compose run -T --no-deps --name "$run_name" \
    -e "BENCHMARK_CURATED_NAMESPACE=$namespace" \
    -e "BENCHMARK_EXPORT_ROOT=${BENCHMARK_EXPORT_ROOT:-/home/jovyan/data/history}" \
    -e "BENCHMARK_JOBS_DIR=${BENCHMARK_JOBS_DIR:-/home/jovyan/work/jobs}" \
    --entrypoint /bin/bash spark -ec '
    target=/home/jovyan/lake/warehouse/$BENCHMARK_CURATED_NAMESPACE
    if [[ -e $target ]]; then
      printf "Benchmark namespace already exists: %s\n" "$BENCHMARK_CURATED_NAMESPACE" >&2
      exit 2
    fi
    exec python /home/jovyan/work/benchmarks/measure_command.py \
      /bin/bash /home/jovyan/work/benchmarks/run_full_benchmark_inside.sh "$@"
  ' bash "$@"
elif [[ $mode == full-verify ]]; then
  # Record verification as its own measured command so a mismatch has an
  # exit code in the BENCHMARK record without changing the rebuild timing.
  docker compose run -T --no-deps --name "$run_name" --entrypoint python spark \
    /home/jovyan/work/benchmarks/measure_command.py spark-submit \
    "${BENCHMARK_JOBS_DIR:-/home/jovyan/work/jobs}/verify_curated_benchmark.py" \
    "$@" --namespace "$namespace"
elif [[ $mode == layout ]]; then
  namespace="benchmark_layout_${run_name//-/_}"
  docker compose run -T --no-deps --name "$run_name" --entrypoint python spark \
    /home/jovyan/work/benchmarks/measure_command.py spark-submit "$@" \
    /home/jovyan/work/jobs/benchmark_recent_layout.py --namespace "$namespace"
elif [[ $mode == month || $mode == month-verify || $mode == development-verify ]]; then
  namespace=curated
  checks=()
  if [[ $mode != month ]]; then
    checks+=(--verify-against-current)
  fi
  if [[ $mode == development-verify ]]; then
    docker compose run -T --no-deps --name "$run_name" \
      -e "BENCHMARK_DEV_DATASET=${BENCHMARK_DEV_DATASET:-}" \
      --entrypoint /bin/bash spark -ec '
        dataset=${BENCHMARK_DEV_DATASET:-}
        if [[ -z $dataset ]]; then
          dataset="${COHORT:?Set COHORT in .env or pass BENCHMARK_DEV_DATASET}-dev-002"
        fi
        if [[ ! $dataset =~ ^[[:alnum:]_.-]+$ || $dataset == . || $dataset == .. ]]; then
          printf "Pass a development dataset folder name.\n" >&2
          exit 2
        fi
        exec python /home/jovyan/work/benchmarks/measure_command.py spark-submit "$@" \
          /home/jovyan/work/jobs/rebuild_month.py "/home/jovyan/data/$dataset" \
          --namespace development --month 2026-03 --verify-against-current
      ' bash "$@"
  else
    docker compose run -T --no-deps --name "$run_name" --entrypoint python spark \
      /home/jovyan/work/benchmarks/measure_command.py spark-submit "$@" \
      /home/jovyan/work/jobs/rebuild_month.py /home/jovyan/data/history \
      --namespace "$namespace" --month 2026-03 "${checks[@]}"
  fi
else
  printf 'Unknown benchmark mode %s.\n' "$mode" >&2
  exit 2
fi
