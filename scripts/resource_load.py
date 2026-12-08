"""Apply a bounded CPU and memory load for a live dashboard demonstration."""

from __future__ import annotations

import argparse
import math
import time


MIB = 1024 * 1024
MAX_DURATION_SECONDS = 120
MAX_MEMORY_MB = 96


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create a short, bounded CPU and memory load for this node."
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=30,
        help=f"run duration in seconds (1-{MAX_DURATION_SECONDS}; default: 30)",
    )
    parser.add_argument(
        "--memory-mb",
        type=int,
        default=64,
        help=f"memory to allocate in MiB (0-{MAX_MEMORY_MB}; default: 64)",
    )
    args = parser.parse_args()
    if not math.isfinite(args.duration) or not 1 <= args.duration <= MAX_DURATION_SECONDS:
        parser.error(f"--duration must be between 1 and {MAX_DURATION_SECONDS} seconds")
    if not 0 <= args.memory_mb <= MAX_MEMORY_MB:
        parser.error(f"--memory-mb must be between 0 and {MAX_MEMORY_MB} MiB")
    return args


def main() -> None:
    args = parse_args()
    memory = bytearray(args.memory_mb * MIB)
    # Touch each page so the operating system accounts the allocation as resident.
    for offset in range(0, len(memory), 4096):
        memory[offset] = 1

    deadline = time.monotonic() + args.duration
    print(
        f"Applying CPU load and holding {args.memory_mb} MiB for {args.duration:g} seconds.",
        flush=True,
    )
    iterations = 0
    while time.monotonic() < deadline:
        iterations += 1

    print(f"Load finished after {iterations:,} CPU-loop iterations.", flush=True)


if __name__ == "__main__":
    main()
