"""Summarize successful Spark tasks and tagged layout queries from event logs."""

import argparse
from collections import defaultdict
from collections.abc import Iterator
import json
from pathlib import Path
from statistics import median
import subprocess
from typing import Any, cast


def read_events(directory: Path) -> Iterator[dict[str, Any]]:
    """Stream completed event records without loading a whole log into memory."""
    logs = sorted(directory.glob("events_*.zstd"))
    if not logs:
        raise ValueError(f"No Spark event logs found in {directory}")
    for path in logs:
        with subprocess.Popen(
            ["zstd", "-dc", "--", str(path)], stdout=subprocess.PIPE,
            encoding="utf-8",
        ) as process:
            if process.stdout is None:
                raise RuntimeError(f"Could not read {path}")
            for line in process.stdout:
                yield cast(dict[str, Any], json.loads(line))
            if process.wait() != 0:
                raise RuntimeError(f"Could not decompress {path}")


def summarize(directory: Path) -> None:
    """Print stage costs and query-level bytes from Spark's task metrics."""
    groups: dict[tuple[int, int], str] = {}
    stages: dict[tuple[int, int], tuple[str, int]] = {}
    tasks: dict[tuple[int, int], dict[int, tuple[int, int, int, int, int]]] = defaultdict(dict)
    for entry in read_events(directory):
        kind = entry["Event"]
        if kind == "SparkListenerStageSubmitted":
            # Associate the executed attempt with the query that submitted it.
            # A later job can list the same dependency without executing it.
            properties = cast(dict[str, str], entry.get("Properties") or {})
            group = properties.get("spark.jobGroup.id")
            if group:
                info = entry["Stage Info"]
                groups[(info["Stage ID"], info["Stage Attempt ID"])] = group
        elif kind == "SparkListenerStageCompleted":
            info = entry["Stage Info"]
            if "Failure Reason" not in info:
                key = (info["Stage ID"], info["Stage Attempt ID"])
                stages[key] = (
                    info["Stage Name"], info.get("Completion Time", 0) - info.get("Submission Time", 0)
                )
        elif kind == "SparkListenerTaskEnd":
            if entry["Task End Reason"]["Reason"] != "Success":
                continue
            info = entry["Task Info"]
            metrics = entry["Task Metrics"]
            read = metrics.get("Shuffle Read Metrics", {})
            key = (entry["Stage ID"], entry["Stage Attempt ID"])
            tasks[key][info["Index"]] = (
                info["Finish Time"] - info["Launch Time"],
                metrics.get("Input Metrics", {}).get("Bytes Read", 0),
                read.get("Local Bytes Read", 0) + read.get("Remote Bytes Read", 0),
                metrics.get("Memory Bytes Spilled", 0), metrics.get("Disk Bytes Spilled", 0),
            )

    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    for key, (name, elapsed) in sorted(stages.items(), key=lambda stage: -stage[1][1]):
        if not tasks[key]:
            continue
        duration, *metrics = zip(*tasks[key].values())
        sums = [sum(values) for values in metrics]
        attribution = ("application_total", groups[key]) if key in groups else ("application_total",)
        for group in attribution:
            for index, amount in enumerate(sums):
                totals[group][index] += amount
        print(json.dumps({
            "stage": key[0], "stage_name": name, "elapsed_ms": elapsed, "tasks": len(duration),
            "median_task_ms": median(duration), "max_task_ms": max(duration),
            "input_bytes": sums[0], "shuffle_read_bytes": sums[1], "disk_spill_bytes": sums[3],
        }))
    for group, sums in sorted(totals.items()):
        print(json.dumps({
            "group": group, "input_bytes": sums[0], "shuffle_read_bytes": sums[1],
            "memory_spill_bytes": sums[2], "disk_spill_bytes": sums[3],
        }))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_directory", type=Path)
    summarize(parser.parse_args().event_directory)
