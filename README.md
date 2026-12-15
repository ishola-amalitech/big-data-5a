# Kloud Kart · Big Data Lab 5A

- [Lab brief](lab_brief.md) defines the requirements and grading criteria.
- [docker-compose.yml](docker-compose.yml) and [.env.example](.env.example)
  configure the lab from the project root.
- [config/](config/) contains the Spark and Iceberg settings.
- [provided_resources/](provided_resources/) contains the supplied generator
  and original Pandas baseline. See the [lab commands](provided_resources/README.md).
- `work/` is mounted at `/home/jovyan/work`. Batch jobs live in `work/jobs/`
  and benchmark tools live in `work/benchmarks/`.

## Submission status

| Deliverable | Status |
| --- | --- |
| [Runtime report](docs/01_runtime_report.md) | Pandas failure, Spark stages, both rebuild target misses, and the measured 90-day layout experiments. |
| [Data findings](docs/02_data_findings.md) | Development and full-export diagnoses verified for `cohort_1`. |
| [Curated history](docs/03_curated_history.md) | Three Iceberg tables verified on development and full exports. The first full rebuild took 29 min 53 s. The prior-week baseline is provisional. |
| [Iceberg evolution and Finance corrections](docs/04_iceberg_evolution.md) | Schema and partition changes, Finance replacements, and two full-cohort March reruns verified. Both reruns exceeded the three-minute target. |
| [Flash Sale Planner](docs/05_flash_sale_planner.md) | Improvement for comparing flash-sale slots, sales forecasts, stock checks, and break-even scenarios. |
| [Promotion workload benchmark](docs/06_benchmark_workload.md) | Spark and DuckDB reconciled at current and triple volume. |
| [Execution engine ADR](decisions/ADR-001-execution-engine.md) | Proposed single-machine reporting decision. |
| [Curated layout ADR](decisions/ADR-002-curated-recent-layout.md) | Proposed decision on rewriting existing files in the last 90 days. |
| [Spark tuning ADR](decisions/ADR-003-spark-task-imbalance.md) | Proposed process for investigating uneven tasks and evaluating tuning. |
| Nana's memo and recovery evidence | Upcoming milestones. |

## Local setup

Run Compose from the project root. On a fresh checkout, copy the example to
`.env`, then set `COHORT` to the assigned seed and `JUPYTER_TOKEN` to a local
token. The default `WORK_DIR=./work` is relative to the root.

```sh
mkdir -p work/jobs
cp -n .env.example .env
```

After filling in the local settings, validate them with
`docker compose --profile history --profile baseline config --quiet`.
The raw exports, Iceberg warehouse, and Spark event logs live in Docker volumes.
The default Pandas command writes `work/baseline_report.csv`. The measured
benchmark uses a separate output path inside the named benchmark container.
If you created volumes using the old Compose location, use
`docker compose -p provided_resources` from the root to keep using that project.

Version the supplied example configuration, source code, and curated lab
deliverables. Keep the local environment file, generated datasets, warehouse
files, and raw logs out of Git. Include aggregate counts and run identifiers
in submitted evidence. Keep row-level customer and order IDs out of reports.

### Local Python environment

The project supports Python 3.13 and was type-checked with Python 3.13.18
on the host. From the project root, use uv to install the locked
dependencies into `.venv` and run the strict type checks.

```sh
uv sync --locked
uv run --locked pyright
```

In VS Code, select the project's `.venv` with **Python: Select Interpreter**
if the workspace already has another interpreter selected. Run Spark jobs
and lab benchmarks in the Docker containers to use the pinned resources
and shared data volumes.
