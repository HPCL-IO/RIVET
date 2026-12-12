"""Compare both socket schedulers of one RIVET ELF with the stock Linux client."""
import argparse
from pathlib import Path
import platform
import re
import shlex
import tempfile

import stock
from matrix import checksum
from run import binary, save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--benchmark", default="redis-benchmark")
    parser.add_argument("--server-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--poll-us", type=int, default=300)
    parser.add_argument("--no-hardware-counters", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.connections = 8
    args.client_threads = 1
    args.client_cpus = [args.client_cpu]
    if args.rounds < 1 or args.output.exists() or args.server_cpu == args.client_cpu:
        parser.error("Select separate CPUs, at least one round and a new output path")
    if not re.fullmatch("[0-9a-fA-F]{40}", args.revision):
        parser.error("Supply the full source revision")
    args.benchmark = binary(args.benchmark)
    args.server = args.server.resolve(strict=True)
    data = {
        "revision": args.revision, "kernel": platform.release(), "server_cpu": args.server_cpu,
        "client_cpu": args.client_cpu, "poll_us": args.poll_us, "rivet_sha256": checksum(args.server),
        "benchmark_sha256": checksum(Path(args.benchmark)), "samples": [],
    }
    if args.profile:
        data["profile_sha256"] = checksum(args.profile)
    cases = [(1, 65536, 256, 200000), (16, 1024, 64, 1000000), (64, 1024, 64, 500000)]
    with tempfile.TemporaryDirectory(prefix="rivet-epoll-group-") as directory:
        paths = {}
        for mode, enabled in (("off", 0), ("on", 1)):
            path = Path(directory, f"rivet-{mode}")
            path.write_text(f'#!/bin/sh\nRIVET_EXPERIMENTAL_EPOLL={enabled} exec {shlex.quote(str(args.server))} "$@"\n')
            path.chmod(0o700)
            paths[mode] = {"RIVET": str(path)}
        for rnd in range(args.rounds):
            rotate = rnd % len(cases)
            for pos, (depth, keys, size, count) in enumerate(cases[rotate:] + cases[:rotate]):
                order = ("off", "on") if (rnd + pos) % 2 == 0 else ("on", "off")
                for mode in order:
                    samples = stock.measure(args, "RIVET", paths[mode], depth, rnd, size, keys, count)
                    for row in samples:
                        row["mode"] = mode
                    data["samples"].extend(samples)
                    save(args.output, data)
                print(f"round {rnd + 1}, pipeline {depth}", flush=True)


if __name__ == "__main__":
    main()
