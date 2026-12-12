"""Compare two standalone RIVET executables with checked stock TCP traffic on Linux."""
import argparse
from pathlib import Path
import platform

import stock
from matrix import checksum
from run import binary, save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--benchmark", default="redis-benchmark")
    parser.add_argument("--server-cpu", required=True, type=int)
    parser.add_argument("--client-cpu", required=True, type=int)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--depth", type=int, default=16)
    parser.add_argument("--keys", type=int, default=1024)
    parser.add_argument("--size", type=int, default=64)
    parser.add_argument("--requests", type=int, default=262144)
    parser.add_argument("--poll-us", type=int, default=0)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists() or args.server_cpu == args.client_cpu:
        parser.error("Choose a new output file and separate server and client CPUs")
    if min(args.rounds, args.depth, args.keys, args.size, args.requests) < 1 or args.poll_us < 0:
        parser.error("Use positive workload dimensions and a nonnegative poll interval")
    args.connections = 8
    args.client_threads = 1
    args.client_cpus = [args.client_cpu]
    args.no_hardware_counters = False
    args.benchmark = binary(args.benchmark)
    servers = {"base": binary(args.base), "candidate": binary(args.candidate)}
    result = {
        "kernel": platform.release(), "network_poll_us": args.poll_us, "samples": [],
        "sha256": {k: checksum(Path(v)) for k, v in dict(servers, benchmark=args.benchmark).items()},
    }
    for rnd in range(args.rounds):
        for tag in (("base", "candidate") if rnd % 2 == 0 else ("candidate", "base")):
            rows = stock.measure(args, "RIVET", {"RIVET": servers[tag]}, args.depth, rnd,
                                 args.size, args.keys, args.requests)
            for row in rows:
                row["mode"] = tag
            result["samples"].extend(rows)
            save(args.output, result)


if __name__ == "__main__":
    main()
