"""Time a lab command inside a fresh pinned container."""

import json
from pathlib import Path
import resource
import subprocess
import sys
import time


def measure(command: list[str]) -> int:
    """Run one command and log process and pinned-container measurements."""
    # Cgroup v2 observes the whole container. getrusage reports on the
    # measured child command and the descendants it reaps.
    cgroup = Path("/sys/fs/cgroup")
    memory_limit = (cgroup / "memory.max").read_text().strip()
    if memory_limit == "max":
        raise SystemExit("Run the benchmark inside a lab container with a memory limit.")
    # Use a monotonic clock. Keep the nonzero exit status available so we can
    # still report memory and timing when a command is killed.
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
        "container_memory_limit_bytes": int(memory_limit),
        "container_cpu_max": (cgroup / "cpu.max").read_text().strip(),
        "container_oom_kills": int(memory_events["oom_kill"]),
        "exit_code": exit_code,
    }
    print("BENCHMARK " + json.dumps(metrics), flush=True)
    return exit_code


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("Usage: measure_command.py COMMAND [ARGUMENT ...]")
    raise SystemExit(measure(sys.argv[1:]))
