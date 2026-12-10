# Runtime report

## Milestone 1 Pandas baseline

All three development exports use the provisional seed `lab5a-dev`. Counts
come from Parquet metadata. The Pandas service uses 2 CPUs and 2 GiB of
RAM with swap disabled.

| Export | Scale | Clickstream rows | Order lines |
| --- | ---: | ---: | ---: |
| `dev-002` | 0.02 | 2,156,683 | 105,418 |
| `dev-003` | 0.03 | 3,231,119 | 158,443 |
| `dev-005` | 0.05 | 5,398,733 | 264,866 |

Each export has 9,198 clickstream files and 25 order files.

| Run | Elapsed | Peak Pandas RSS | Peak container memory | Result |
| --- | ---: | ---: | ---: | --- |
| `lab5a-pandas-002-measured` | 42.85 s (timed child process) | 1,547.23 MiB | 1,500.03 MiB | Exit 0, 74 promotion rows, zero cgroup OOM kills |
| `lab5a-pandas-003` | 64.03 s (timed child process) | 2,109.21 MiB | 2,048.00 MiB | Exit 137, one cgroup OOM kill |
| `lab5a-pandas-005` | 52.42 s (timed child process) | 2,107.63 MiB | 2,048.00 MiB | Exit 137, one cgroup OOM kill |

The 2% measured run recorded 57.35 CPU seconds across the Pandas process's
threads. These are individual timings with no cache reset. Promotion
calculation correctness remains unverified.

The 3% and 5% runs recorded 85.70 and 72.69 CPU seconds respectively.
Both hit the memory limit during clickstream processing, before the script
announced reading order files. In each run, the recorder counted one
cgroup OOM kill and Docker reported `OOMKilled=true`. Docker's event log
also confirmed the `oom` event for the 5% run. The largest tested scale to
finish is 0.02, and the smallest tested scale with a confirmed OOM is 0.03.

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
| `COHORT` | Compose passes this seed into the Spark container for the standard generator command. For these development runs, we passed `--cohort lab5a-dev` directly. |
| `WORK_DIR` | Defaults to `./work` on the host. Spark and Pandas mount it at `/home/jovyan/work`, where the measurement wrapper is available under `benchmarks/`. |
| `JUPYTER_TOKEN` | Authenticates access to JupyterLab. Set it in the local `.env` and keep the value out of Git and reports. |
| `JUPYTER_PORT`, `SPARK_UI_PORT`, `SPARK_UI_PORT_2`, `HISTORY_PORT` | Set the host ports for JupyterLab, the live Spark UI, a second Spark UI, and the history server. The defaults are 8888, 4040, 4041, and 18080, respectively. |
| `BASELINE_DATASET` | Selects the raw export for the standard Pandas Compose command and defaults to `history`. The measured runs select the export explicitly with `--data`. |

See the checked-in defaults in the [.env example](../.env.example).

### Reproduce the measured runs

Run these commands from the project root. The measurement wrapper runs Adwoa's original script
as a child process, forwards `--data` and `--out`, and preserves the exit
status, including 137 when the child receives `SIGKILL`. It uses Python's
process accounting and Linux cgroup v2 counters inside the container.
[measure_pandas.py](../work/benchmarks/measure_pandas.py)

Use `scale` for the generator's volume multiplier, `dataset` for the export
folder shared by Spark and Pandas, and `run` for the named Pandas container.
Use the corresponding scale and folder from the export table to repeat
the other runs, with a fresh container name each time.

```bash
scale=0.03
dataset=dev-003
run=lab5a-pandas-003-repeat

# Generate only if the export folder is empty or does not exist.
docker compose exec -T spark python /home/jovyan/tools/generate_history.py \
  --cohort lab5a-dev --scale "$scale" --out "/home/jovyan/data/$dataset"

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
measurements with `docker logs lab5a-pandas-003-repeat`. If the entire
container is killed before the wrapper can print its summary, check
`docker inspect` for `OOMKilled` and `docker events` for an `oom` event.

The shared measurement template at `Resources/templates.md` was unavailable
when these results were recorded.
