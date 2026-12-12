"""Compare the completion probe and standalone servers with a stock redis-benchmark."""
import argparse
from contextlib import contextmanager, nullcontext
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import resource
import socket
import subprocess
import sys
import time

from matrix import checksum, expect, launch, request
from run import binary, canary, drivers, pressure, save, server

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from linux_process_counters import ProcessCounters
from compare_linux_processes import cpu_topology, own_listener

LABELS = ("RIVET", "epoll", "defer", "Redis", "Valkey", "Dragonfly/uring")
POSITION = (0, 1, 5, 2, 4, 3)


def key(i):
    return f"key:{i:012d}".encode()


def populate(port, keys, value):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        for first in range(0, keys, 256):
            indexes = range(first, min(keys, first + 256))
            sock.sendall(b"".join(request(b"SET", key(i), value) for i in indexes))
            expect(sock, b"+OK\r\n" * len(indexes))


def check_state(port, keys, expected, marker=None):
    wrote = 0
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        with sock.makefile("rb") as stream:
            for first in range(0, keys, 256):
                indexes = range(first, min(keys, first + 256))
                sock.sendall(b"".join(request(b"GET", key(i)) for i in indexes))
                for i in indexes:
                    header = stream.readline()
                    if header != b"$%d\r\n" % len(expected):
                        raise ValueError(f"Missing or invalid value at key {i}: {header!r}")
                    value = stream.read(len(expected))
                    if stream.read(2) != b"\r\n":
                        raise ValueError(f"Truncated value at key {i}")
                    if value == expected:
                        wrote += 1
                    elif marker is None or value != marker:
                        raise ValueError(f"Wrong value at key {i}")
    return wrote


def command(args, port, op, keys, size, count, depth, connections):
    return [args.benchmark, "-h", "127.0.0.1", "-p", str(port), "-c", str(connections),
            "-r", str(keys), "-d", str(size), "-n", str(count), "-P", str(depth),
            "-t", op.lower(), "--csv"]


def client_row(output, op):
    rows = list(csv.DictReader(io.StringIO(output)))
    if len(rows) != 1 or rows[0].pop("test") != op:
        raise RuntimeError(f"Unexpected client output {output!r}")
    return {k: float(v) for k, v in rows[0].items()}


def bench(args, port, op, keys, size, count, depth):
    affinity = ",".join(str(cpu) for cpu in args.client_cpus)
    cmd = ["taskset", "-c", affinity, *command(args, port, op, keys, size, count, depth, args.connections)]
    if args.client_threads > 1:
        cmd += ["--threads", str(args.client_threads)]
    run = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=180)
    return client_row(run.stdout, op)


def parallel_bench(args, port, op, keys, size, count, depth, rnd):
    from parallel_load import run_clients
    cpus = args.client_cpus
    each, connections = count // len(cpus), args.connections // len(cpus)
    cmd = command(args, port, op, keys, size, each, depth, connections)
    rows, duration = run_clients(cmd, cpus, 12341 + rnd * 256)
    for row in rows:
        row["commands"] = each
        row.update(client_row(row.pop("stdout"), op))
    p99 = [row["p99_latency_ms"] for row in rows]
    return {"rps": count * 1e9 / duration, "parallel_wall_ns": duration,
            "min_client_p99_ms": min(p99), "max_client_p99_ms": max(p99), "clients": rows}


def reference_value(args, port, size):
    bench(args, port, "SET", 1, size, 64, 1)
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request(b"GET", key(0)))
        with sock.makefile("rb") as stream:
            if stream.readline() != b"$%d\r\n" % size:
                raise ValueError("Cannot read the stock benchmark's value")
            result = stream.read(size)
            if len(result) != size or stream.read(2) != b"\r\n":
                raise ValueError("Incomplete stock benchmark value")
            return result


def process_cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return [int(fields[i]) / ticks for i in (11, 12)]


@contextmanager
def participant(args, label, paths):
    if label in ("epoll", "defer"):
        with launch(args, label, args.poll_us, {}) as ready:
            yield ready
    else:
        spin = args.poll_us if label in ("RIVET", "Dragonfly/uring", "Dragonfly/epoll300") else 0
        with server(label, paths, args.server_cpu, spin) as ready:
            yield ready


def measure(args, label, paths, depth, rnd, size, keys, count):
    samples = []
    with participant(args, label, paths) as (child, port):
        if not own_listener(child, port):
            raise RuntimeError(f"{label} does not own the loopback listener")
        actual_drivers = drivers(child.pid)
        expect_ring = label in ("defer", "Dragonfly/uring")
        if ("anon_inode:[io_uring]" in actual_drivers) != expect_ring:
            raise ValueError(f"{label} kernel driver: {actual_drivers}")
        value = reference_value(args, port, size)
        marker = bytes(byte ^ 255 for byte in value)
        bench(args, port, "SET", keys, size, min(count, 100000), 64)
        for op in (("SET", "GET") if rnd % 2 == 0 else ("GET", "SET")):
            populate(port, keys, marker if op == "SET" else value)
            measured_cpus = [args.server_cpu, *args.client_cpus]
            available = canary(measured_cpus)
            load = pressure()
            cpu = process_cpu(child.pid)
            prior = resource.getrusage(resource.RUSAGE_CHILDREN)
            monitor = ProcessCounters(child.pid)
            switches = monitor.switches()
            event_counter = None if args.no_hardware_counters else monitor
            with event_counter or nullcontext():
                start = time.monotonic()
                if getattr(args, "independent_clients", False):
                    row = parallel_bench(args, port, op, keys, size, count, depth, rnd)
                else:
                    row = bench(args, port, op, keys, size, count, depth)
                elapsed = time.monotonic() - start
            usage = resource.getrusage(resource.RUSAGE_CHILDREN)
            consumed = [x - y for x, y in zip(process_cpu(child.pid), cpu)]
            switch_delta = {k: v - switches[k] for k, v in monitor.switches().items()}
            available_after = canary(measured_cpus)
            load_after = pressure()
            matched = check_state(port, keys, value, marker if op == "SET" else None)
            minimum = .9 * keys * (1 - math.exp(-count / keys)) if op == "SET" else keys
            if matched < minimum:
                raise ValueError(f"{label} changed {matched} keys, expected at least {minimum}")
            samples.append({
                "label": label,
                "depth": depth,
                "round": rnd + 1,
                "op": op,
                "commands": count,
                "keys": keys,
                "value_bytes": size,
                "validated_keys": keys,
                "stock_values": matched,
                "payload_sha256": hashlib.sha256(value).hexdigest(),
                "wall": elapsed,
                "server_user": consumed[0],
                "server_sys": consumed[1],
                "client_user": usage.ru_utime - prior.ru_utime,
                "client_sys": usage.ru_stime - prior.ru_stime,
                "client_switches": [usage.ru_nvcsw - prior.ru_nvcsw, usage.ru_nivcsw - prior.ru_nivcsw],
                "server_switches": switch_delta,
                "server_counters": event_counter.result if event_counter else None,
                "kernel_drivers": actual_drivers,
                "canary_before": available,
                "canary_after": available_after,
                "pressure_before": load,
                "pressure_after": load_after,
                **row,
            })
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="completion probe")
    parser.add_argument("--rivet", required=True)
    parser.add_argument("--benchmark", default="redis-benchmark")
    parser.add_argument("--server-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--client-cpus", help="comma-separated cores for the stock load client")
    parser.add_argument("--client-threads", type=int, default=1)
    parser.add_argument("--independent-clients", action="store_true",
                        help="start one synchronized single-threaded process per client CPU")
    parser.add_argument("--depths", type=int, choices=(1, 16, 64), nargs="+")
    parser.add_argument("--ceiling-peer", choices=("Dragonfly/epoll300", "Redis/100"),
                        default="Dragonfly/epoll300")
    parser.add_argument("--connections", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--poll-us", type=int, default=300)
    parser.add_argument("--p1-ceiling", "--standalone-ceiling", action="store_true",
                        help="compare the epoll C ABI probe with standalone servers at depth one")
    parser.add_argument("--no-hardware-counters", action="store_true")
    parser.add_argument("--memory-gib", type=int)
    parser.add_argument("--binary-file", action="append", default=[], metavar="LABEL=ELF",
                        help="record the ELF digest when a loader wrapper starts a participant")
    parser.add_argument("--p1-requests", type=int, default=200000)
    parser.add_argument("--p16-requests", type=int, default=1000000)
    parser.add_argument("--p64-requests", type=int, default=500000)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--resume", action="store_true",
                        help="continue an interrupted output with the same configuration")
    args = parser.parse_args()
    if args.output.exists() != args.resume or args.rounds < 1 or args.server_cpu == args.client_cpu:
        parser.error("Use --resume for an existing output, a positive round count and separate CPUs")
    if not 1 <= args.connections <= 256:
        parser.error("The completion probe supports 1 to 256 connections")
    if args.client_cpus:
        try:
            args.client_cpus = [int(c) for c in args.client_cpus.split(",")]
        except ValueError:
            parser.error("Client CPUs must be comma-separated integers")
    else:
        args.client_cpus = [args.client_cpu]
    if args.client_cpus[0] != args.client_cpu:
        parser.error("The first client CPU must match --client-cpu")
    cpus = [args.server_cpu, *args.client_cpus]
    if len(set(cpus)) != len(cpus) or not set(cpus) <= os.sched_getaffinity(0):
        parser.error("Server and client CPUs must be distinct and available")
    topology = [cpu_topology(cpu) for cpu in cpus]
    if len({(item["physical_package_id"], item["core_id"]) for item in topology}) != len(cpus):
        parser.error("Select distinct guest physical cores")
    if not 1 <= args.client_threads <= min(len(args.client_cpus), args.connections):
        parser.error("Each load thread needs a client CPU and a connection")
    if args.client_threads > 1 and args.connections % args.client_threads:
        parser.error("Connections must divide evenly across the load threads")
    if args.independent_clients:
        if args.client_threads != 1 or len(args.client_cpus) < 2 or args.connections % len(args.client_cpus):
            parser.error("Independent processes require one thread each and evenly divided connections")
        for depth, count in ((1, args.p1_requests), (16, args.p16_requests), (64, args.p64_requests)):
            if (not args.depths or depth in args.depths) and (count < 1 or count % (depth * len(args.client_cpus))):
                parser.error("Each independent process must have a positive whole number of batches")
    if args.depths and len(set(args.depths)) != len(args.depths):
        parser.error("Pipeline depths must be unique")
    if args.memory_gib is not None:
        if args.memory_gib < 1:
            parser.error("The memory limit must be positive")
        limit = args.memory_gib * 1024**3
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    args.server = args.server.resolve(strict=True)
    args.benchmark = binary(args.benchmark)
    paths = {"RIVET": binary(args.rivet), "Redis": binary("redis-server"),
             "Valkey": binary("valkey-server"), "Dragonfly": binary("dragonfly")}
    paths_to_hash = dict(paths, benchmark=args.benchmark, probe=args.server)
    cpu_model = next(
        line.split(":", 1)[1].strip()
        for line in Path("/proc/cpuinfo").read_text().splitlines()
        if line.startswith("model name")
    )
    data = {
        "kernel": platform.release(), "cpu_model": cpu_model,
        "server_cpu": args.server_cpu, "client_cpu": args.client_cpu,
        "poll_us": args.poll_us, "rounds": args.rounds,
        "sha256": {k: checksum(Path(p)) for k, p in paths_to_hash.items()},
        "versions": {}, "samples": [],
    }
    if args.memory_gib is not None:
        data["memory_gib"] = args.memory_gib
    if args.client_threads != 1 or len(args.client_cpus) != 1:
        data["client_threads"] = args.client_threads
        data["client_cpus"] = args.client_cpus
    if args.independent_clients:
        data["independent_clients"] = len(args.client_cpus)
        data["connections"] = args.connections
        data["interval"] = "start barrier release through last process exit"
    if args.binary_file:
        data["elf_sha256"] = {}
        for item in args.binary_file:
            label, sep, filename = item.partition("=")
            if not sep or label not in paths_to_hash or label in data["elf_sha256"]:
                parser.error("Binary files require a distinct participant label and path")
            data["elf_sha256"][label] = checksum(Path(filename).resolve(strict=True))
    for name in ("benchmark", "Redis", "Valkey", "Dragonfly"):
        run = subprocess.run([paths_to_hash[name], "--version"], capture_output=True, text=True, check=True)
        data["versions"][name] = (run.stdout + run.stderr).strip()
    cases = [(1, 65536, 256, args.p1_requests), (16, 1024, 64, args.p16_requests),
             (64, 1024, 64, args.p64_requests)]
    labels = LABELS
    if args.p1_ceiling:
        if not args.depths:
            cases = cases[:1]
        labels = ("RIVET", "epoll", "Redis", "Valkey", "Dragonfly", args.ceiling_peer)
        data["connections"] = args.connections
        data["participants"] = list(labels)
    if args.depths:
        cases = [case for case in cases if case[0] in args.depths]
        data["depths"] = [case[0] for case in cases]
    previous = []
    if args.resume:
        checkpoint = json.loads(args.output.read_text())
        previous = checkpoint.pop("samples")
        if checkpoint != {key: value for key, value in data.items() if key != "samples"}:
            parser.error("Output metadata differs from the current executables or configuration")
        if len(previous) % 2 or len(previous) > 2 * args.rounds * len(cases) * len(labels):
            parser.error("Incomplete or oversized output checkpoint")
    payload_digests = {}
    for rnd in range(args.rounds):
        rot = rnd % len(cases)
        for depth, keys, size, count in cases[rot:] + cases[:rot]:
            for index in POSITION:
                label = labels[(index + rnd) % len(labels)]
                offset = len(data["samples"])
                if offset < len(previous):
                    rows = previous[offset:offset + 2]
                    order = ["SET", "GET"] if rnd % 2 == 0 else ["GET", "SET"]
                    if [row["op"] for row in rows] != order or any(
                        (row["label"], row["depth"], row["round"], row["keys"],
                         row["value_bytes"], row["commands"], row["validated_keys"])
                        != (label, depth, rnd + 1, keys, size, count, keys) for row in rows
                    ):
                        parser.error("Output samples differ from the requested order or workload")
                else:
                    rows = measure(args, label, paths, depth, rnd, size, keys, count)
                for row in rows:
                    digest = row["payload_sha256"]
                    if payload_digests.setdefault(size, digest) != digest:
                        raise ValueError(f"{label} disagrees about the stock client payload")
                data["samples"].extend(rows)
                if offset >= len(previous):
                    save(args.output, data)
            print(f"round {rnd + 1}, pipeline {depth}, {len(data['samples'])} samples", flush=True)


if __name__ == "__main__":
    main()
