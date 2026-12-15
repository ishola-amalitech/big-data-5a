# Runtime report

## Assigned cohort setup

The local `.env` sets `COHORT=cohort_1`, the instructor-assigned seed.
Compose passes it to Spark. The development exports use the
`cohort_1-dev-002`, `cohort_1-dev-003`, and `cohort_1-dev-005` folders.

### Pandas baseline with `cohort_1`

On 2026-12-14 these runs used the supplied Pandas script in a fresh
container per scale on the same Docker Desktop / WSL 2 lab host. Each
container had 2 CPUs, 2 GiB of RAM and no additional swap. The lab image
was `quay.io/jupyter/pyspark-notebook:2026-07-13` with Python 3.13.14,
Pandas 2.2.3, NumPy 2.4.6 and PyArrow 24.0.0. Input row
counts come from the Parquet footers. Peak container memory includes file
cache. Docker confirmed one OOM kill for each failed run.

| Export | Scale | Clickstream rows | Order lines | Elapsed | Peak Pandas RSS | Peak container memory | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `cohort_1-dev-002` | 0.02 | 2,165,073 | 106,023 | 42.81 s | 1,544.21 MiB | 1,492.83 MiB | Exit 0, 74 promotion rows |
| `cohort_1-dev-003` | 0.03 | 3,236,230 | 159,680 | 47.24 s | 2,108.67 MiB | 2,048.00 MiB | Exit 137, OOM |
| `cohort_1-dev-005` | 0.05 | 5,396,923 | 265,662 | 43.56 s | 2,106.95 MiB | 2,048.00 MiB | Exit 137, OOM |

The largest tested successful scale was 0.02. Both larger runs were killed
before reporting that the inputs had loaded. A successful exit establishes
that the script completed at that scale. The data findings document known
errors in its promotion metrics. Spark's Docker limits were also rechecked
at 4 CPUs, 6 GiB and no additional swap. Timings are single runs on this host.
[Data findings](02_data_findings.md#assigned-cohort-cohort_1)

### Reproduce the measured runs

The measurement wrapper runs Adwoa's original script as a child process,
forwards `--data` and `--out`, and preserves the exit
status, including 137 when the child receives `SIGKILL`. It uses Python's
process accounting and Linux cgroup v2 counters inside the container.
[measure_pandas.py](../work/benchmarks/measure_pandas.py)

From the project root, select a scale and export name from the table.
Run the generator only for an empty or absent output folder. The named
baseline containers are `lab5a-cohort1-pandas-002`, `-003`, and `-005`
with the same prefix. Use a fresh container name for another measurement.

```bash
scale=0.02
dataset=cohort_1-dev-002
run=lab5a-cohort1-pandas-002-repeat

docker compose exec -T spark bash -c \
  'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --scale "$1" --out "/home/jovyan/data/$2"' \
  bash "$scale" "$dataset"
docker compose --profile baseline run -T --name "$run" \
  pandas /home/jovyan/work/benchmarks/measure_pandas.py \
  --data "/home/jovyan/data/$dataset" --out /tmp/baseline_report.csv
```

The wrapper prints one `BENCHMARK` JSON line with the command, elapsed
time, CPU time, peak memory, memory limit, OOM kill count, and exit code.
Elapsed time measures the Pandas process from launch to exit. CPU time
adds the time spent across its threads. Peak RSS measures the Pandas
process's resident memory. Peak cgroup memory covers the whole container,
including file cache, and is the measure to compare with the memory limit.

The commands keep each named container after it exits. Retrieve the
measurements with `docker logs "$run"`. If the entire
container is killed before the wrapper can print its summary, check
`docker inspect` for `OOMKilled` and `docker events` for an `oom` event.

### Spark setup verification

Docker confirmed 4 CPUs and 6 GiB of RAM with no swap for Spark. A
`spark-submit` smoke job ran Spark 4.1.2 in local mode, confirmed that
`SHOW NAMESPACES IN lake` succeeds, and counted 10 synthetic rows.
The live UI returned HTTP 200 for application `local-1796901105892`.
The history server indexed the same application as completed. The history
container inherits the image's Jupyter health check, so its Docker health
status can show unhealthy while the history endpoint is working.

### Local setup variables

| Variable | How the lab uses it |
| --- | --- |
| `COHORT` | Compose passes the assigned seed to Spark. The generator uses it with the selected scale to reproduce the export. |
| `WORK_DIR` | Defaults to `./work` on the host. Spark and Pandas mount it at `/home/jovyan/work`, where the measurement wrapper is available under `benchmarks/`. |
| `JUPYTER_TOKEN` | Authenticates access to JupyterLab. Set it in the local `.env` and keep the value out of Git and reports. |
| `JUPYTER_PORT`, `SPARK_UI_PORT`, `SPARK_UI_PORT_2`, `HISTORY_PORT` | Set the host ports for JupyterLab, the live Spark UI, a second Spark UI, and the history server. The defaults are 8888, 4040, 4041, and 18080, respectively. |
| `BASELINE_DATASET` | Selects the raw export for the standard Pandas Compose command and defaults to `history`. The measured runs select the export explicitly with `--data`. |

See the checked-in defaults in the [.env example](../.env.example).

The shared measurement template at `Resources/templates.md` was unavailable
when these results were recorded. Before submission, transfer the evidence
to that template once it is available. The first full Spark build and its
timing are in the [curated-history report](03_curated_history.md#first-full-cohort-run).
The [March-only rebuild runs](04_iceberg_evolution.md#full-cohort-verification)
record the monthly timings and their misses. The Spark-to-Pandas
comparison and file-layout experiments remain open.
