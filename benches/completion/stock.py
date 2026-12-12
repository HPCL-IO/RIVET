"""Compare the completion probe and standalone servers with a stock redis-benchmark."""
import argparse
from contextlib import contextmanager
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


def bench(args, port, op, keys, size, count, depth):
    cmd = ["taskset", "-c", str(args.client_cpu), args.benchmark, "-h", "127.0.0.1", "-p",
           str(port), "-c", "8", "-r", str(keys), "-d", str(size), "-n", str(count),
           "-P", str(depth), "-t", op.lower(), "--csv"]
    run = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=180)
    rows = list(csv.DictReader(io.StringIO(run.stdout)))
    if len(rows) != 1 or rows[0].pop("test") != op:
        raise RuntimeError(f"Unexpected client output {run.stdout!r}")
    return {k: float(v) for k, v in rows[0].items()}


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
        spin = args.poll_us if label in ("RIVET", "Dragonfly/uring") else 0
        with server(label, paths, args.server_cpu, spin) as ready:
            yield ready


def measure(args, label, paths, depth, rnd, size, keys, count):
    samples = []
    with participant(args, label, paths) as (child, port):
        actual_drivers = drivers(child.pid)
        expect_ring = label in ("defer", "Dragonfly/uring")
        if ("anon_inode:[io_uring]" in actual_drivers) != expect_ring:
            raise ValueError(f"{label} kernel driver: {actual_drivers}")
        value = reference_value(args, port, size)
        marker = bytes(byte ^ 255 for byte in value)
        bench(args, port, "SET", keys, size, min(count, 100000), 64)
        for op in (("SET", "GET") if rnd % 2 == 0 else ("GET", "SET")):
            populate(port, keys, marker if op == "SET" else value)
            available = canary([args.server_cpu, args.client_cpu])
            load = pressure()
            cpu = process_cpu(child.pid)
            prior = resource.getrusage(resource.RUSAGE_CHILDREN)
            event_counter = ProcessCounters(child.pid)
            with event_counter:
                start = time.monotonic()
                row = bench(args, port, op, keys, size, count, depth)
                elapsed = time.monotonic() - start
            usage = resource.getrusage(resource.RUSAGE_CHILDREN)
            consumed = [x - y for x, y in zip(process_cpu(child.pid), cpu)]
            available_after = canary([args.server_cpu, args.client_cpu])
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
                "server_counters": event_counter.result,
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
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--poll-us", type=int, default=300)
    parser.add_argument("--p1-requests", type=int, default=200000)
    parser.add_argument("--p16-requests", type=int, default=1000000)
    parser.add_argument("--p64-requests", type=int, default=500000)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists() or args.rounds < 1 or args.server_cpu == args.client_cpu:
        parser.error("Select a new output file, a positive round count and separate CPUs")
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
    for name in ("benchmark", "Redis", "Valkey", "Dragonfly"):
        run = subprocess.run([paths_to_hash[name], "--version"], capture_output=True, text=True, check=True)
        data["versions"][name] = (run.stdout + run.stderr).strip()
    cases = [(1, 65536, 256, args.p1_requests), (16, 1024, 64, args.p16_requests),
             (64, 1024, 64, args.p64_requests)]
    payload_digests = {}
    for rnd in range(args.rounds):
        rot = rnd % len(cases)
        for depth, keys, size, count in cases[rot:] + cases[:rot]:
            for index in POSITION:
                label = LABELS[(index + rnd) % len(LABELS)]
                rows = measure(args, label, paths, depth, rnd, size, keys, count)
                for row in rows:
                    digest = row["payload_sha256"]
                    if payload_digests.setdefault(size, digest) != digest:
                        raise ValueError(f"{label} disagrees about the stock client payload")
                data["samples"].extend(rows)
                save(args.output, data)
            print(f"round {rnd + 1}, pipeline {depth}, {len(data['samples'])} samples", flush=True)


if __name__ == "__main__":
    main()
