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
| [Curated history](docs/03_curated_history.md) | Three Iceberg tables verified on development and full exports. The first full rebuild took 29 min 53 s. The report compares each promotion with the eligible prior-week window. |
| [Iceberg evolution and Finance corrections](docs/04_iceberg_evolution.md) | Schema and partition changes, Finance replacements, and two full-cohort March reruns verified. Both reruns exceeded the three-minute target. |
| [Flash Sale Planner and review dashboard](docs/05_flash_sale_planner.md#run-the-app) | Streamlit demo of curated queries, Finance time travel, benchmark and recovery evidence, and flash-sale planning. |
| [Promotion workload benchmark](docs/06_benchmark_workload.md) | Spark and DuckDB reconciled at current and triple volume. |
| [Execution engine ADR](decisions/ADR-001-execution-engine.md) | Use one-machine reporting at tested volumes and reassess if it fails the deadline. |
| [Curated layout ADR](decisions/ADR-002-curated-recent-layout.md) | Keep existing files and partition new writes by day and category. |
| [Spark tuning ADR](decisions/ADR-003-spark-task-imbalance.md) | Use task and stage evidence before promoting tuning changes. |
| [Reconciliation ADR](decisions/ADR-004-reconcile-events-orders-and-finance.md) | Reconcile event copies, order versions, and Finance requests before publication. |
| [Promotion comparison ADR](decisions/ADR-005-promotion-comparison-window.md) | Use the eligible prior-week window as the ordinary-day baseline. |
| [Recovery runbook](runbooks/recovery.md) | Completion checks, scoped repair, rollback, and verified disposable maintenance commands. |
| [Interrupted-write rehearsal](postmortems/01-interrupted-iceberg-write.md) | Stopped writer, snapshot visibility, and orphan cleanup verified. |
| [Schema-change rehearsal](postmortems/02-unsupported-clickstream-schema.md) | Unsupported change rejected before publication and the March retry verified. |
| [Nana’s decision memo](docs/07_nana_decision_memo.md) | Budget and computing recommendation based on the verified promotion figures. |
| ADR format | All five ADRs use the shared ADR template. |

## Local setup

Run Compose from the project root. On a fresh checkout, copy the example to
`.env`, then set `COHORT` to the assigned seed and `JUPYTER_TOKEN` to a local
token. The default `WORK_DIR=./work` is relative to the root.

Before starting Compose, choose the project whose volumes you want to use.
If you already created volumes from the original `provided_resources/`
location, run `export COMPOSE_PROJECT_NAME=provided_resources` in your shell
before using the commands below. Fresh checkouts can use the default.

```sh
mkdir -p work/jobs
cp -n .env.example .env
```

After filling in the local settings, validate them with
`docker compose --profile history --profile baseline config --quiet`.
The raw exports, Iceberg warehouse, and Spark event logs live in Docker volumes.
The default Pandas command writes `work/baseline_report.csv`. The measured
benchmark uses a separate output path inside the named benchmark container.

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

### Run the pipeline

Start Compose from the repository root. The supplied generator guide
uses a generic `dev` folder. Generate the assigned-cohort development
export at the path used by this repository's build and rehearsal commands.
Use an empty or absent output folder.
[Supplied setup guide](provided_resources/README.md)

```sh
docker compose up -d
docker compose exec -T spark bash -c '
  python /home/jovyan/tools/generate_history.py \
    --cohort "${COHORT:?Set COHORT in .env}" --scale 0.02 \
    --out "/home/jovyan/data/${COHORT}-dev-002"
'
```

Build the events, order lines, and promotion report in that order.
Apply the schema and partition changes and then the Finance replacements.
The full commands, input paths, and expected checks are in the
[build procedure](docs/03_curated_history.md#full-cohort-rebuild)
and [evolution procedure](docs/04_iceberg_evolution.md).

For a monthly repair, use the command and completion checks in the
[recovery runbook](runbooks/recovery.md#retry-one-month). The same
runbook includes disposable maintenance and rehearsal commands.

## Run the Streamlit review

If the aggregate exports are already prepared, launch from the project root.

```bash
uv run --locked streamlit run work/planner/app.py \
  --server.address 127.0.0.1 --server.port 8501
```

Open the [local review dashboard](http://127.0.0.1:8501). Follow the
[demo setup and walkthrough](docs/05_flash_sale_planner.md#run-the-app)
to refresh the exports or reproduce the benchmark inputs.
