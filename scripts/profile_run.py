import argparse
import csv
import json
import math
import re
import subprocess
import sys
import time

from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]


def docker(*args):
    return subprocess.check_output(
        ["docker", *args],
        cwd=ROOT,
        text=True,
        timeout=15,
    ).strip()


def memory_mib(value):
    """
    Convert Docker memory usage values to MiB.

    Examples:
        25.4MiB / 8GiB
        1.2GiB / 8GiB
        512KiB / 8GiB
    """

    used = value.split("/")[0].strip()

    match = re.fullmatch(
        r"([0-9.]+)\s*([KMGT]?i?B)",
        used,
        re.I,
    )

    if not match:
        raise ValueError(
            f"Unexpected memory value: {used}"
        )

    number, unit = match.groups()

    unit = unit.upper()

    power = "BKMGT".index(unit[0])

    base = 1024 if "I" in unit else 1000

    return float(number) * base**power / 2**20


def sample(container_ids):
    """
    Request one resource sample from Docker.
    """

    raw = docker(
        "stats",
        "--no-stream",
        "--format",
        "{{json .}}",
        *container_ids.values(),
    )

    result = {}

    for line in raw.splitlines():
        row = json.loads(line)

        container_id = row["ID"]

        matches = [
            service
            for service, full_id in container_ids.items()
            if container_id and full_id.startswith(container_id)
        ]

        if len(matches) != 1:
            raise RuntimeError(
                "Unexpected container ID in docker stats"
            )

        cpu = float(
            row["CPUPerc"].removesuffix("%")
        )

        memory = memory_mib(
            row["MemUsage"]
        )

        if not math.isfinite(cpu) or not math.isfinite(memory):
            raise ValueError(
                "Invalid Docker resource measurement"
            )

        result[matches[0]] = (cpu, memory)

    if result.keys() != container_ids.keys():
        raise RuntimeError(
            "Missing container resource sample"
        )

    return result


def main():
    parser = argparse.ArgumentParser(
        description="Telecom Alarm Engine resource profiler"
    )

    parser.add_argument(
        "mode",
        choices=["http", "udp"],
        help="Benchmark transport",
    )

    parser.add_argument(
        "--count",
        type=int,
        required=True,
        help="Number of events",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="HTTP concurrency",
    )

    parser.add_argument(
        "--pps",
        type=int,
        default=25,
        help="UDP packets per second",
    )

    args = parser.parse_args()

    if args.mode == "http":
        executable = (
            "loadgen.exe"
            if sys.platform == "win32"
            else "loadgen"
        )

        command = [
            str(ROOT / "bin" / executable),
            "-n",
            str(args.count),
            "-c",
            str(args.workers),
        ]

    else:
        command = [
            sys.executable,
            str(ROOT / "scripts" / "udp_benchmark.py"),
            "--unique",
            str(args.count),
            "--pps",
            str(args.pps),
            "--retry-every",
            "0",
        ]

    # Check that the alarm engine is ready.
    with urlopen(
        "http://127.0.0.1:8080/readyz",
        timeout=5,
    ) as response:
        readiness = json.load(response)

        if readiness.get("status") != "ready":
            raise RuntimeError(
                "Alarm engine is not ready"
            )

    # Resolve actual Docker container IDs.
    container_ids = {
        service: docker(
            "compose",
            "ps",
            "-q",
            service,
        )
        for service in ("engine", "db")
    }

    if any(
        not re.fullmatch("[0-9a-f]{12,64}", container_id)
        for container_id in container_ids.values()
    ):
        raise RuntimeError(
            "Expected one running engine and one database"
        )

    # Verify that Docker statistics are available.
    sample(container_ids)

    now = datetime.now(timezone.utc)

    folder = (
        ROOT
        / "benchmarks"
        / "results"
        / now.strftime(
            f"{args.mode}-%Y%m%dT%H%M%S%fZ"
        )
    )

    folder.mkdir(parents=True)

    print("========================================")
    print(" Telecom Alarm Engine Resource Profiler")
    print("========================================")
    print("Mode:", args.mode)
    print("Events:", args.count)
    print("Output:", folder)
    print("Starting workload...", flush=True)

    metadata = {
        "started_utc": now.isoformat(),
        "command": command,
        "containers": container_ids,
    }

    report_path = folder / "run.json"

    report_path.write_text(
        json.dumps(metadata, indent=2),
        encoding="utf-8",
    )

    measurements = {
        name: []
        for name in container_ids
    }

    log_path = folder / "workload.txt"

    csv_path = folder / "samples.csv"

    with (
        log_path.open(
            "w",
            encoding="utf-8",
        ) as output,

        csv_path.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as csv_file,
    ):
        writer = csv.writer(csv_file)

        writer.writerow([
            "utc",
            "elapsed_s",
            "service",
            "cpu_pct",
            "memory_mib",
        ])

        start = time.monotonic()

        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=output,
            stderr=subprocess.STDOUT,
        )

        try:
            while process.poll() is None:
                values = sample(container_ids)

                # Exclude samples completed after the workload exited.
                if process.poll() is not None:
                    break

                elapsed = round(
                    time.monotonic() - start,
                    3,
                )

                timestamp = datetime.now(
                    timezone.utc
                ).isoformat()

                for name, (cpu, memory) in values.items():
                    writer.writerow([
                        timestamp,
                        elapsed,
                        name,
                        cpu,
                        round(memory, 3),
                    ])

                    measurements[name].append(
                        (cpu, memory)
                    )

                    print(
                        f"{elapsed:7.2f}s | "
                        f"{name:8s} | "
                        f"CPU: {cpu:7.2f}% | "
                        f"Memory: {memory:8.2f} MiB",
                        flush=True,
                    )

                csv_file.flush()

        finally:
            if process.poll() is None:
                process.kill()

            process.wait()

    print()
    print("============ Workload Results ============")

    print(
        log_path.read_text(
            encoding="utf-8",
            errors="replace",
        )
    )

    metadata["exit_code"] = process.returncode

    metadata["resources"] = {}

    for name, rows in measurements.items():
        if not rows:
            continue

        cpu_values, memory_values = zip(*rows)

        metadata["resources"][name] = {
            "samples": len(rows),

            "mean_cpu_pct": round(
                mean(cpu_values),
                2,
            ),

            "peak_cpu_pct": max(cpu_values),

            "mean_memory_mib": round(
                mean(memory_values),
                2,
            ),

            "peak_memory_mib": round(
                max(memory_values),
                2,
            ),
        }

    report_path.write_text(
        json.dumps(metadata, indent=2),
        encoding="utf-8",
    )

    print()
    print("============ Resource Summary ============")

    print(
        json.dumps(
            metadata["resources"],
            indent=2,
        )
    )

    print()
    print("Results saved in:", folder)

    if process.returncode != 0:
        raise SystemExit(
            "Workload failed. Inspect workload.txt before continuing."
        )

    if len(measurements["engine"]) < 10:
        print(
            "Short sample: increase workload duration "
            "before comparing resources."
        )


if __name__ == "__main__":
    main()