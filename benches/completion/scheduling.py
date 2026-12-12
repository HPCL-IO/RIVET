"""Compare server scheduling at pipeline depth one with four independent stock clients."""
import argparse
import os
from pathlib import Path
import platform
import resource
import shlex
import tempfile

import stock
from compare_linux_processes import active_network_fds, cpu_topology, own_listener
from matrix import checksum
from run import binary, save, server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("rc4", "yielded", "shared-epoll", "redis", "redis-file", "benchmark", "benchmark-file"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--server-cpu", type=int, default=4)
    parser.add_argument("--client-cpus", default="6,8,10,12")
    parser.add_argument("--requests", type=int, default=200_000)
    args = parser.parse_args()
    args.client_cpus = [int(cpu) for cpu in args.client_cpus.split(",")]
    cpus = [args.server_cpu, *args.client_cpus]
    topology = {cpu: cpu_topology(cpu) for cpu in cpus}
    cores = {(item["physical_package_id"], item["core_id"]) for item in topology.values()}
    if (len(cores) != 5 or len(cpus) != 5 or not set(cpus) <= os.sched_getaffinity(0)
            or args.requests <= 0 or args.requests % 4 or args.output.exists()):
        parser.error("Use five distinct physical cores, a request count divisible by four and a new output")
    args.client_cpu = args.client_cpus[0]
    args.benchmark = binary(str(args.benchmark))
    args.client_threads = 1
    args.connections = 8
    args.poll_us = 300
    args.independent_clients = True
    args.no_hardware_counters = True
    resource.setrlimit(resource.RLIMIT_AS, (8 << 30, 8 << 30))
    identities = {"RC4": args.rc4, "Yielded": args.yielded, "SharedEpoll": args.shared_epoll,
                  "Redis": args.redis_file, "benchmark": args.benchmark_file}
    report = {
        "kernel": platform.release(), "server_cpu": args.server_cpu, "client_cpus": args.client_cpus,
        "cpu_topology": topology, "rounds": 4, "connections": 8, "independent_clients": 4,
        "memory_gib": 8, "poll_us": 300, "requests": args.requests,
        "elf_sha256": {key: checksum(path.resolve(strict=True)) for key, path in identities.items()},
        "shared_epoll_enabled": True, "round_order": [], "samples": [],
    }
    with tempfile.TemporaryDirectory() as directory:
        wrapper = Path(directory) / "rivet-shared-epoll"
        target = shlex.quote(str(args.shared_epoll.resolve(strict=True)))
        wrapper.write_text(f'#!/bin/sh\nRIVET_NETWORK_BACKEND=tokio RIVET_EXPERIMENTAL_EPOLL=1 exec {target} "$@"\n')
        wrapper.chmod(0o700)
        targets = {"RC4": args.rc4, "Yielded": args.yielded, "SharedEpoll": wrapper, "Redis": args.redis}
        path = {"RIVET": str(wrapper)}
        with server("RIVET", path, args.server_cpu, args.poll_us) as (proc, port):
            if not own_listener(proc, port):
                raise RuntimeError("Shared epoll server did not own its listener")
            evidence = active_network_fds(proc.pid, port, args.connections)
            if evidence["nested_eventpoll_registrations"] < 1 or max(evidence["sockets_per_eventpoll"]) < 8:
                raise RuntimeError(f"Shared epoll registration was not observed: {evidence}")
            report["shared_epoll_check"] = evidence
        labels = list(targets)
        for rnd in range(4):
            order = [labels[(rnd + i) % 4] for i in (0, 1, 3, 2)]
            report["round_order"].append(order)
            for name in order:
                base = "Redis" if name == "Redis" else "RIVET"
                executable = str(targets[name].resolve(strict=True))
                for row in stock.measure(args, base, {base: executable}, 1, rnd, 256, 65_536, args.requests):
                    row["label"] = name
                    report["samples"].append(row)
                save(args.output, report)
            print(f"round {rnd + 1}: {len(report['samples'])} verified intervals", flush=True)


if __name__ == "__main__":
    main()
