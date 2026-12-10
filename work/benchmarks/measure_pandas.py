"""Run the supplied Pandas baseline and emit its measurements into Docker logs."""

import json
from pathlib import Path
import resource
import subprocess
import sys
import time


def main():
    cgroup = Path("/sys/fs/cgroup")
    command = [
        sys.executable,
        "/home/jovyan/baseline/analyst_promo_report.py",
        *sys.argv[1:],
    ]
    started = time.perf_counter()
    result = subprocess.run(command, check=False)
    elapsed = time.perf_counter() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    exit_code = result.returncode
    if exit_code < 0:
        exit_code = 128 - exit_code

    # The child RSS is useful alongside the container peak, which includes page cache.
    memory_events = dict(
        line.split() for line in (cgroup / "memory.events").read_text().splitlines()
    )
    metrics = {
        "command": command,
        "elapsed_seconds": round(elapsed, 3),
        "process_cpu_seconds": round(usage.ru_utime + usage.ru_stime, 3),
        "process_peak_rss_kib": usage.ru_maxrss,
        "container_peak_bytes": int((cgroup / "memory.peak").read_text()),
        "container_memory_limit_bytes": int((cgroup / "memory.max").read_text()),
        "container_oom_kills": int(memory_events["oom_kill"]),
        "exit_code": exit_code,
    }
    print("BENCHMARK " + json.dumps(metrics), flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
