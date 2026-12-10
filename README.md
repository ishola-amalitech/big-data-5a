# Kloud Kart · Big Data Lab 5A

- [Lab brief](lab_brief.md) defines the requirements and grading criteria.
- [docker-compose.yml](docker-compose.yml) and [.env.example](.env.example)
  configure the lab from the project root.
- [config/](config/) contains the Spark and Iceberg settings.
- [provided_resources/](provided_resources/) contains the supplied generator
  and original Pandas baseline. See the [lab commands](provided_resources/README.md).
- [Runtime report](docs/01_runtime_report.md) contains the benchmark results
  and reproduction commands.
- `work/` is mounted at `/home/jovyan/work`. Batch jobs live in `work/jobs/`
  and benchmark tools live in `work/benchmarks/`.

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
The Pandas baseline writes a generated `baseline_report.csv` into `work/`.
If you created volumes using the old Compose location, use
`docker compose -p provided_resources` from the root to keep using that project.

Version the supplied example configuration, source code, and curated lab
deliverables. Keep the local environment file, generated datasets, warehouse
files, and raw logs out of Git.

### Local Python environment

From the project root, use uv to install the locked dependencies into
`.venv` and run the same strict type checks used for the project jobs.

```sh
uv sync --locked
uv run pyright
```

In VS Code, select the project's `.venv` with **Python: Select Interpreter**
if the workspace already has another interpreter selected. Run Spark jobs
and lab benchmarks in the Docker containers to use the pinned resources
and shared data volumes.
