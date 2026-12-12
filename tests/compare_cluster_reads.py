"""Measure two-key cross-shard reads as unrelated data grows, with validated replies."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import statistics
import tempfile
import time

import redis
from redis.cluster import key_slot
from compare_protocols import receive, sha256
from verify_cluster import coordinated, item
from verify_native_topology import Client
from verify_network import port, process, wait_for


def probe(args, executable, current, extra, clients):
    with tempfile.TemporaryDirectory() as work, ExitStack() as stack:
        root = Path(work)
        endpoints = set()
        while len(endpoints) < 4:
            endpoints.add(port())
        ports = list(endpoints)
        nodes = [
            dict(redis=f"127.0.0.1:{ports[i]}", native=f"127.0.0.1:{ports[i + 2]}")
            for i in range(2)
        ]
        config = root / "cluster.json"
        config.write_text(json.dumps(dict(directory="data", nodes=nodes)))
        env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
        env.update(RIVET_CLUSTER_CONFIG=str(config), TOKIO_WORKER_THREADS="2", RIVET_FSYNC="always")
        if args.server_cpu is not None:
            os.sched_setaffinity(0, {args.server_cpu})
        try:
            child = stack.enter_context(process(executable, [], env, root / "run.log"))
        finally:
            if clients is not None:
                os.sched_setaffinity(0, clients)
        keys = []
        for i in range(2):
            c = stack.enter_context(redis.Redis(port=ports[i], protocol=2, socket_timeout=15))
            wait_for(c.ping, [child])
            tag = next(key for n in range(1000) if key_slot(key := f"{{k{n}}}".encode()) // 8192 == i)
            keys.append(tag)
            assert c.set(tag, b"value")
            for start in range(0, extra // 2, 256):
                assert c.mset({tag + str(n).encode(): b"x" * 64
                               for n in range(start, min(start + 256, extra // 2))})
        sock = stack.enter_context(socket.create_connection(("127.0.0.1", ports[0]), timeout=10))
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        query = b"*3\r\n$4\r\nMGET\r\n" + b"".join(
            b"$%d\r\n%s\r\n" % (len(k), k) for k in keys
        )
        expected = b"*2\r\n" + b"$5\r\nvalue\r\n" * 2
        checks = {"resp": (sock, query, expected)}
        if current:
            native = stack.enter_context(Client(ports[2]))
            native.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            packet = coordinated(1, *(item(1, k) for k in keys))
            epoch, rows = native.request(packet)
            assert epoch and len(rows) == 2 and all(r[0] > 0 and r[1:] == (1, b"value") for r in rows)
            native.socket.sendall(packet)
            prefix = bytes(receive(native.socket, 4))
            length = int.from_bytes(prefix, "big")
            assert 16 <= length < 512
            checks["rvt2"] = (native.socket, packet, prefix + receive(native.socket, length - 4))
        samples = {}
        for protocol, (conn, request, expected) in checks.items():
            def run(count):
                for _ in range(count):
                    conn.sendall(request)
                    if receive(conn, len(expected)) != expected:
                        raise RuntimeError("reply changed during measurement")
            run(8)
            start = time.perf_counter_ns()
            run(args.operations)
            samples[protocol] = (time.perf_counter_ns() - start) / args.operations
        return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--server-cpu", type=int)
    parser.add_argument("--client-cpu", type=int)
    parser.add_argument("--operations", type=int, default=128)
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    if args.operations < 1 or args.rounds < 2 or args.rounds % 2:
        parser.error("use positive operations and an even number of rounds")
    if (args.server_cpu is None) != (args.client_cpu is None):
        parser.error("set both affinity arguments or neither")
    if args.client_cpu is not None:
        os.sched_setaffinity(0, {args.client_cpu})
    affinity = os.sched_getaffinity(0) if args.client_cpu is not None else None
    binaries = dict(before=args.before.resolve(), after=args.after.resolve())
    report = dict(
        operations_per_sample=args.operations,
        rounds=args.rounds,
        warmup_per_sample=8,
        server_cpu=args.server_cpu,
        client_cpu=args.client_cpu,
        sha256={key: sha256(exe) for key, exe in binaries.items()},
        scenarios=[],
    )
    for extra in [0, 16_384]:
        samples = []
        for index in range(args.rounds):
            pair = {}
            for name in (list(binaries) if index % 2 == 0 else list(reversed(binaries))):
                pair[name] = probe(args, binaries[name], name == "after", extra, affinity)
            samples.append(pair)
        ratios = [p["before"]["resp"] / p["after"]["resp"] for p in samples]
        summary = dict(
            extra_keys=extra,
            median_paired_resp_speedup=statistics.median(ratios),
            median_ns={k: statistics.median(v) for k, v in [
                ("before_resp", [p["before"]["resp"] for p in samples]),
                ("after_resp", [p["after"]["resp"] for p in samples]),
                ("after_rvt2", [p["after"]["rvt2"] for p in samples]),
            ]},
            samples_ns=samples,
        )
        report["scenarios"].append(summary)
        print(extra, summary["median_ns"], summary["median_paired_resp_speedup"], flush=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
