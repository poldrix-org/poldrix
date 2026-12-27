#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""The memory and CPU settings that follow the server: scripts/render_compose.py fills them in as compose.yaml's
defaults at every deploy, and ./poldrix size shows them. A value in .env wins; an empty one follows the server.

    scripts/sizes.py                 # each setting: this server's value, .env's, and why
    scripts/sizes.py --own           # the settings .env gives a different value than this server's (names only)
"""
import os
import sys
from pathlib import Path

PLATFORM = 7            # GB the platform's own services settle at, without Trino, notebooks and runs


def host() -> tuple[float, int]:
    """This server's memory (GB, as it was bought: 15.6 is 16) and the CPUs it lets processes use."""
    with open("/proc/meminfo") as f:
        kb = next(int(line.split()[1]) for line in f if line.startswith("MemTotal:"))
    return kb / 2**20, len(os.sched_getaffinity(0))


def sizes(memory_gb: float, cores: int) -> dict[str, tuple[str, str]]:
    """{setting: (value, why)}. On 16 GB these are the values the platform always had."""
    sold = 8 * -(-memory_gb // 8)                       # (a 64 GB server reports 62.8: the firmware and kernel keep some)
    gb = max(16, int(sold if memory_gb >= 0.93 * sold else memory_gb))     # (a smaller server: 16 GB's, the least that works)
    cores = max(1, int(cores))
    trino = min(48, max(3, gb * 3 // 16))
    room = gb - PLATFORM - trino                        # for notebooks and runs
    notebook = min(16, max(2, gb // 8))
    run = min(8192, max(3584, gb * 128))                # MB
    budget = max(3 * 3584, room * 1024)
    batch = max(3, min(budget // run, cores // 2))
    streaming = 1 if gb < 64 else 2
    cpus = min(cores, max(4, min(16, cores // 2)))
    return {
        "TRINO_MEM_LIMIT": (f"{trino}g", "SQL engine: 3/16 of the memory"),
        "TRINO_MIN_DRIVERS": (str(max(8, min(4 * cores, trino * 8 // 5))), "SQL readers per query, by the engine's memory"),
        "NOTEBOOK_MEM_LIMIT": (f"{notebook}G", "one person's notebook server: 1/8 of the memory, 16 GB at most"),
        "NOTEBOOK_CPU_LIMIT": (str(cpus), "half the cores, 4 to 16"),
        "PIPELINES_RUN_MEMORY_MB": (str(run), "one run, unless its pipeline asks for more: 1/8 of the memory, 3.5 to 8 GB"),
        "PIPELINES_RUN_MEMORY_MAX_MB": (str(max(7168, gb * 256)), "the most a pipeline may ask for: 1/4 of the memory"),
        "PIPELINES_RUN_CPUS": (str(cpus), "half the cores, 4 to 16"),
        "POLDRIX_RUNS_MEMORY_MB": (str(budget), f"all runs together: what's left beside the platform ({PLATFORM} GB) and SQL"),
        "POLDRIX_BATCH_RUNS": (str(batch), "batch runs at once: as many as fit, two cores each"),
        "POLDRIX_STREAMING_JOBS": (str(streaming), "streaming jobs at once"),
        "POLDRIX_RUNS_AT_ONCE": (str(batch + streaming), "batch runs and streaming jobs together"),
        "FILESQL_MEM_LIMIT": (f"{min(8, max(2, gb // 16))}g", "SQL over files: 1/16 of the memory"),
    }


def defaults(memory_gb: float, cores: int) -> dict[str, str]:
    return {k: v for k, (v, _) in sizes(memory_gb, cores).items()}


def main(args: list[str]) -> int:
    from render_compose import dotenv
    env = dotenv(Path(__file__).resolve().parent.parent)
    memory, cores = host()
    rows = [(k, v, env.get(k, ""), why) for k, (v, why) in sizes(memory, cores).items()]
    if args == ["--own"]:
        print("\n".join(k for k, v, own, _ in rows if own and own.lower() != v.lower()))
        return 0
    print(f"This server: {memory:.1f} GB of memory, {cores} CPUs\n")
    print(f"{'setting':<29}{'fits here':<11}{'in .env':<11}why")
    for k, v, own, why in rows:
        print(f"{k:<29}{v:<11}{(own or '(follows)') + (' *' if own and own.lower() != v.lower() else ''):<11}{why}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
