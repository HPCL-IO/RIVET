"""Align a Linux server's request boundaries with the client's epoll waits."""

import argparse
from bisect import bisect_right
import hashlib
import math
import os
from pathlib import Path
import platform
import struct
import tempfile
import time

import stock
import timeline
from matrix import checksum
from run import binary, save


ROW = struct.Struct("<QQQQ")
NAMES = ("before_read", "handling", "writing", "after_write")


def align(trace, files, op, depth, size, count):
    request_size = len(stock.request(op.encode(), stock.key(0), *([bytes(size)] if op == "SET" else []))) * depth
    response_size = (5 if op == "SET" else size + len(str(size)) + 5) * depth
    raw = trace.read_bytes()
    reads, sends, waits = [], [], []
    pending, sockets = set(), set()
    for start, end, cpu, fd, n, kind in timeline.CLIENT_EVENT.iter_unpack(raw):
        if kind == 0 and n == request_size:
            if fd in pending:
                raise ValueError("Two outstanding batches on the same socket")
            pending.add(fd)
            sockets.add(fd)
            sends.append(start)
        elif kind == 1 and n == response_size:
            if fd not in pending:
                raise ValueError("Reply without a matching request")
            pending.remove(fd)
            reads.append(end)
        elif kind == 2:
            waits.append((start, end, cpu))
    if pending or len(sockets) != 8:
        raise ValueError("Expected exactly eight fully drained sockets")
    rows = []
    hashes = []
    for path in sorted(files):
        data = path.read_bytes()
        data_rows = [row[:3] for row in ROW.iter_unpack(data)
                     if row[3] == response_size and sends[0] <= row[0] <= reads[-1]]
        if len(data_rows) >= 32:
            hashes.append(hashlib.sha256(data).hexdigest())
            rows.extend(data_rows)
    rows.sort()
    n = count // depth
    if (len(sends), len(reads), len(rows), len(hashes)) != (n, n, n, 8):
        raise ValueError(f"Unexpected request, reply, server or socket counts {len(sends)}, {len(reads)}, {len(rows)}, {len(hashes)}, expected {n}")
    if any(not (s <= a <= b <= c and b <= r) for s, (a, b, c), r in zip(sends, rows, reads)):
        raise ValueError("Inconsistent causal order")
    if any(a[2] > b[0] for a, b in zip(rows, rows[1:])):
        raise ValueError("Concurrent writes or reads in server trace")
    samples = []
    for start, end, cpu in waits:
        consumed = bisect_right(reads, start)
        if consumed < 16 or consumed >= n - 16 or bisect_right(sends, start) - consumed != 8:
            continue
        bounds = [start, *(max(start, min(t, end)) for t in rows[consumed]), end]
        samples.append((end - start, max(0, end - start - cpu), [b - a for a, b in zip(bounds, bounds[1:])]))
    if not samples:
        raise ValueError("No overlapping eight-socket intervals")
    def classify(limit):
        subset = [(w, c, d) for w, c, d in samples if w >= limit]
        total = sum(w for w, _, _ in subset)
        times = {k: sum(d[i] for _, _, d in subset) for i, k in enumerate(NAMES)}
        if sum(times.values()) != total:
            raise ValueError("Inconsistent interval breakdown")
        return {"calls": len(subset), "total_ns": total, "off_cpu_ns": sum(c for _, c, _ in subset),
                "stages_ns": times}
    return {
        "confirmed_batches": n, "client_sha256": hashlib.sha256(raw).hexdigest(),
        "server_traces_sha256": hashes, "elapsed_ns": reads[-1] - sends[0],
        "handler": timeline.distribution([b - a for a, b, c in rows]),
        "write": timeline.distribution([c - b for a, b, c in rows]),
        "all": classify(0), "ge50us": classify(50000), "ge100us": classify(100000),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rivet", required=True)
    parser.add_argument("--client-probe", required=True)
    parser.add_argument("--benchmark", default="redis-benchmark")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--server-cpu", type=int, default=4)
    parser.add_argument("--client-cpu", type=int, default=6)
    parser.add_argument("--poll-us", type=int, default=300)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--depths", type=int, choices=(1, 16, 64), nargs="+", default=[1, 16, 64])
    parser.add_argument("--counts", type=int, nargs=3, default=[32768, 131072, 262144])
    args = parser.parse_args()
    if args.output.exists() or args.rounds < 1 or args.server_cpu == args.client_cpu:
        parser.error("Choose a new filename, positive rounds and distinct CPUs")
    if any(c % d or not 512 <= c // d <= 131072 for c, d in zip(args.counts, (1, 16, 64))):
        parser.error("Choose 512 to 131072 complete batches per depth")
    args.connections, args.client_threads, args.client_cpus = 8, 1, [args.client_cpu]
    args.benchmark = binary(args.benchmark)
    args.rivet = binary(args.rivet)
    args.client_probe = str(Path(args.client_probe).resolve(strict=True))
    report = {"cpus": [args.server_cpu, args.client_cpu], "kernel": platform.release(), "poll_us": args.poll_us,
              "sha256": {k: checksum(Path(getattr(args, k))) for k in ("rivet", "benchmark", "client_probe")}, "rows": []}
    counts = dict(zip((1, 16, 64), args.counts))
    for rnd in range(args.rounds):
        for depth in args.depths:
            count = counts[depth]
            keys, size = (65536, 256) if depth == 1 else (1024, 64)
            for traced in ((False, True) if rnd % 2 == 0 else (True, False)):
                with tempfile.TemporaryDirectory() as tmp:
                    directory = Path(tmp)
                    if traced:
                        os.environ["SOCKET_TIMELINE"] = tmp
                    else:
                        os.environ.pop("SOCKET_TIMELINE", None)
                    with stock.participant(args, "RIVET", {"RIVET": args.rivet}) as (proc, port):
                        value = stock.reference_value(args, port, size)
                        marker = bytes(b ^ 255 for b in value)
                        stock.bench(args, port, "SET", keys, size, 65536, 64)
                        for op in (("SET", "GET") if rnd % 2 == 0 else ("GET", "SET")):
                            stock.populate(port, keys, marker if op == "SET" else value)
                            if traced:
                                time.sleep(.05)
                                prior = set(directory.glob("turns-*.bin"))
                            trace = directory / (op + ".bin")
                            sample = timeline.measured(args, port, op, keys, size, count, depth, proc.pid,
                                                       trace if traced else None)
                            if traced:
                                deadline = time.monotonic() + 4
                                files = set(directory.glob("turns-*.bin")) - prior
                                while len(files) < 8 and time.monotonic() < deadline:
                                    time.sleep(.01)
                                    files = set(directory.glob("turns-*.bin")) - prior
                                time.sleep(.02)
                                files = set(directory.glob("turns-*.bin")) - prior
                                sample["alignment"] = align(trace, files, op, depth, size, count)
                            matched = stock.check_state(port, keys, value, marker if op == "SET" else None)
                            minimum = keys * (1 - math.exp(-count / keys)) * .9 if op == "SET" else keys
                            if matched < minimum:
                                raise ValueError("Unexpected final keyspace")
                            report["rows"].append(dict(round=rnd + 1, op=op, depth=depth, traced=traced,
                                                       commands=count, keys=keys, matched=matched, **sample))
                            save(args.output, report)
                            print(rnd + 1, depth, op, traced, sample["rps"], flush=True)


if __name__ == "__main__":
    main()
