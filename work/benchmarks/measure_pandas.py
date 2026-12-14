"""Run the supplied Pandas baseline and emit its measurements into Docker logs."""

import json
from pathlib import Path
import resource
import subprocess
import sys
import time


def main() -> int:
    """Run the original analyst script and print one JSON measurement record."""
    # The lab uses cgroup v2. Its counters describe the whole laptop container,
    # while getrusage below reports on the child process running Pandas.
    cgroup = Path("/sys/fs/cgroup")
    command = [
        sys.executable,
        "/home/jovyan/baseline/analyst_promo_report.py",
        *sys.argv[1:],
    ]
    # Use a monotonic clock. Keep the nonzero exit status available so we can
    # still report memory and timing when the analyst script is killed.
    started = time.perf_counter()
    result = subprocess.run(command, check=False)
    elapsed = time.perf_counter() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    exit_code = result.returncode
    if exit_code < 0:
        # subprocess reports signals as negative values. Convert to the shell
        # convention so a SIGKILL shows up as exit 137 in the benchmark report.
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
