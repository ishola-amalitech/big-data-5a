#!/usr/bin/env bash
# Use the supplied service limits in a new container. Keep named containers
# available for inspecting exit status and OOM state after a failed run.
set -euo pipefail

if [[ $# -lt 4 ]]; then
  printf 'Usage: %s {spark|duckdb} {spark|pandas} DATASET RUN_NAME [SPARK_OPTIONS]\n' "$0" >&2
  exit 2
fi

engine=$1
profile=$2
dataset=$3
run_name=$4
shift 4
if [[ $engine != spark && $engine != duckdb ]] ||
   [[ $profile != spark && $profile != pandas ]] ||
   [[ $engine == spark && $profile != spark ]]; then
  printf 'Use Spark in the spark profile, or DuckDB in either profile.\n' >&2
  exit 2
fi
if [[ ! $dataset =~ ^[[:alnum:]_.-]+$ || $dataset == . || $dataset == .. ||
      ! $run_name =~ ^[[:alnum:]_-]+$ ]]; then
  printf 'Pass a dataset folder name and a unique run name.\n' >&2
  exit 2
fi

docker compose --profile baseline run -T --no-deps --name "$run_name" \
  -e "BENCHMARK_OUTPUT_DIR=${BENCHMARK_OUTPUT_DIR:-/home/jovyan/work/data/benchmarks}" \
  --entrypoint /bin/bash "$profile" -ec '
    engine=$1
    profile=$2
    data="/home/jovyan/data/$3"
    if [[ $BENCHMARK_OUTPUT_DIR != /* ]]; then
      printf "BENCHMARK_OUTPUT_DIR must be an absolute container path.\n" >&2
      exit 2
    fi
    output="$BENCHMARK_OUTPUT_DIR/$4.csv"
    shift 4
    entrypoint=/home/jovyan/work/jobs/benchmark_promotion_report.py
    driver=/home/jovyan/work/benchmarks/measure_command.py
    if [[ $engine == duckdb ]]; then
      # Follow docs/06_benchmark_workload.md to stage the wheel. Installation
      # stays outside the measured command.
      python -m pip install --no-index --no-deps --find-links \
        /home/jovyan/work/data/benchmarks/wheels --target /tmp/lab5a-duckdb duckdb==1.5.4
      threads=2
      memory=1200MiB
      if [[ $profile == spark ]]; then
        threads=4
        memory=4400MiB
      fi
      # Plain Python does not get the bundled Spark Python import paths.
      # The benchmark uses the same schema helpers without starting a JVM.
      # Count glob matches so a missing or ambiguous bundle fails explicitly.
      shopt -s nullglob
      py4j_archives=(/usr/local/spark/python/lib/py4j-*-src.zip)
      if (( ${#py4j_archives[@]} != 1 )); then
        printf "Expected exactly one Py4J source archive in the Spark image.\n" >&2
        exit 2
      fi
      export PYTHONPATH="/tmp/lab5a-duckdb:/usr/local/spark/python/lib/pyspark.zip:${py4j_archives[0]}"
      exec python "$driver" python "$entrypoint" --engine duckdb \
        --data "$data" --out "$output" --threads "$threads" --memory "$memory"
    fi
    exec python "$driver" spark-submit "$@" "$entrypoint" --engine spark --data "$data" --out "$output"
  ' bash "$engine" "$profile" "$dataset" "$run_name" "$@"
