"""Measure eight stock-client connections with a passive Linux loopback packet trace."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import resource
import struct
import subprocess
import tempfile
import time

import stock
from matrix import checksum, request
from run import binary, canary, save

EVENT = struct.Struct("<QIHHB7x")
LIMITS = (10_000, 25_000, 50_000, 100_000, 250_000, 1_000_000)


def distribution(items):
    items = sorted(items)
    if not items:
        return {"count": 0}
    return {
        "count": len(items), "mean_ns": sum(items) / len(items), "max_ns": items[-1],
        **{name: items[min(len(items) - 1, math.ceil(len(items) * q) - 1)]
           for name, q in (("p50_ns", .5), ("p95_ns", .95), ("p99_ns", .99))},
    }


CLIENT_EVENT = struct.Struct("<QQQiiB7x")


def timeline(path, op, depth, value_size, userspace=False):
    raw = path.read_bytes()
    flows = defaultdict(list)
    stamps = []
    waits = []
    if userspace:
        for t, end, cpu, fd, result, kind in CLIENT_EVENT.iter_unpack(raw):
            if kind == 2:
                waits.append((t, end, cpu, result))
            elif result > 0:
                flows[fd].append((t, end, None, result, kind))
    else:
        for t, seq, size, client, reply in EVENT.iter_unpack(raw):
            flows[client].append((t, t, seq, size, reply))
    value = bytes(value_size)
    expected = len(request(op.encode(), stock.key(0), *([value] if op == "SET" else []))) * depth
    response = (5 if op == "SET" else len(b"$%d\r\n" % len(value)) + len(value) + 2) * depth
    intervals = []
    complete = []
    for packets in flows.values():
        if len(packets) < 32:
            continue
        prior_seq = [None, None]
        bursts = []
        for t, end, seq, size, reply in packets:
            if seq is not None and prior_seq[reply] not in (None, seq):
                raise RuntimeError("Missing or overlapping TCP bytes")
            if seq is not None:
                prior_seq[reply] = (seq + size) % (2 ** 32)
            if bursts and bursts[-1][0] == reply:
                bursts[-1][2] = end
                bursts[-1][3] += size
            else:
                bursts.append([reply, t, end, size])
        if bursts[0][0] or len(bursts) < 4:
            continue
        turns = []
        for sent, received in zip(bursts[::2], bursts[1::2]):
            turns.append((sent[1], sent[2], received[1], received[2],
                          sent[3] == expected and received[3] == response))
        valid = [i for i, turn in enumerate(turns) if turn[-1]]
        if len(valid) < 8:
            continue
        start, end = valid[1], valid[-2]
        if any(not turn[-1] for turn in turns[start:end + 1]):
            raise RuntimeError("Unexpected overlapping or incomplete stock batch")
        intervals.append(turns[start:end + 1])
        stamps.extend(p[0] for p in packets)
        complete.append(len(valid))
    if len(intervals) != 8:
        raise RuntimeError(f"Expected eight established benchmark connections, found {len(intervals)}")
    left = max(rows[0][0] for rows in intervals)
    right = min(rows[-1][3] for rows in intervals)
    if right <= left:
        raise RuntimeError("No stable eight-connection interval")
    changes = []
    server, client_gaps = [], []
    for rows in intervals:
        prior = None
        for start, request_end, reply_start, stop, _ in rows:
            if start >= left and stop <= right:
                server.append(reply_start - request_end)
            if prior is not None and prior >= left and start <= right:
                client_gaps.append(start - prior)
            prior = stop
            if start < right and stop > left:
                changes.append((max(left, start), 1))
                changes.append((min(right, stop), -1))
    changes.sort()
    stamps = sorted(t for t in stamps if left <= t <= right)
    occupancy = [0] * 9
    events = []
    last, outstanding = left, 0
    for t, delta in changes:
        occupancy[outstanding] += t - last
        events.append((t, delta))
        last, outstanding = t, outstanding + delta
    occupancy[outstanding] += right - last
    assert outstanding == 0 and sum(occupancy) == right - left
    by_state = [[0] * 9 for _ in LIMITS]
    counts = [[0] * 9 for _ in LIMITS]
    longest = [0] * 9
    event = 0
    outstanding = 0
    for first, second in zip(stamps, stamps[1:]):
        while event < len(events) and events[event][0] <= first:
            outstanding += events[event][1]
            event += 1
        size = second - first
        longest[outstanding] = max(longest[outstanding], size)
        for i, limit in enumerate(LIMITS):
            if size < limit:
                break
            counts[i][outstanding] += 1
            by_state[i][outstanding] += size
    client_wait = {}
    if userspace:
        observed = [w for w in waits if w[0] >= left and w[1] <= right]
        if not observed:
            raise RuntimeError("No epoll calls from the verified eight-socket interval")
        by_ready = Counter(n for _, _, _, n in observed)
        wait_by_pending = [0] * 9
        offcpu_by_pending = [0] * 9
        pos, pending = 0, 0
        for start, end, cpu, _ in observed:
            while pos < len(events) and events[pos][0] <= start:
                pending += events[pos][1]
                pos += 1
            wait_by_pending[pending] += end - start
            offcpu_by_pending[pending] += max(0, end - start - cpu)
        slow = [(b - a, c) for a, b, c, _ in observed if b - a >= 100000]
        slow_offcpu = sum(max(0, w - c) for w, c in slow)
        client_wait = {
            "epoll": {
                "calls": len(observed), "wall_ns": sum(b - a for a, b, _, _ in observed),
                "cpu_ns": sum(c for _, _, c, _ in observed),
                "offcpu_ns": sum(max(0, b - a - c) for a, b, c, _ in observed),
                "calls_ge_100us": len(slow), "offcpu_ge_100us_ns": slow_offcpu,
                "returned_events": dict(by_ready), "wall_ns_by_outstanding": wait_by_pending,
                "offcpu_ns_by_outstanding": offcpu_by_pending,
            },
        }
    return {
        **client_wait, "connections": 8, "interval_ns": right - left, "occupancy_ns": occupancy,
        "confirmed_turns": complete, "payload_events": len(stamps),
        "largest_gap_ns_by_outstanding": longest,
        "gaps": {str(n): {"counts": counts[i], "ns": by_state[i]} for i, n in enumerate(LIMITS)},
        "server_request_end_to_reply_start": distribution(server),
        "client_reply_end_to_request_start": distribution(client_gaps),
        "trace_sha256": hashlib.sha256(raw).hexdigest(),
    }


def sched(pid):
    result = []
    for thread in Path(f"/proc/{pid}/task").iterdir():
        result.append([int(n) for n in (thread / "schedstat").read_text().split()])
    return [sum(column) for column in zip(*result)]


def measured(args, port, op, keys, size, count, depth, pid, client_trace=None):
    cmd = ["taskset", "-c", str(args.client_cpu), args.benchmark, "-h", "127.0.0.1",
           "-p", str(port), "-c", "8", "-r", str(keys), "-d", str(size), "-n", str(count),
           "-P", str(depth), "-t", op.lower(), "--csv"]
    before = sched(pid)
    cpu = stock.process_cpu(pid)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.monotonic_ns()
    env = os.environ.copy()
    if client_trace:
        cmd[3:3] = ["env", f"LD_PRELOAD={args.client_probe}", f"RIVET_CLIENT_TRACE={client_trace}",
                    f"RIVET_CLIENT_TRACE_EVENTS={max(16384, 6 * count // depth)}"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as p:
        os.waitid(os.P_PID, p.pid, os.WEXITED | os.WNOWAIT)
        elapsed = time.monotonic_ns() - start
        client = sched(p.pid)
        text, errors = p.communicate()
        if p.returncode:
            raise RuntimeError(errors.decode())
    after = sched(pid)
    cpu = [b - a for a, b in zip(cpu, stock.process_cpu(pid))]
    final = resource.getrusage(resource.RUSAGE_CHILDREN)
    result, = csv.DictReader(io.StringIO(text.decode()))
    if result.pop("test") != op:
        raise RuntimeError("Wrong command in stock client output")
    return {
        **{k: float(v) for k, v in result.items()}, "process_wall_ns": elapsed,
        "client_sched": client, "server_sched": [b - a for a, b in zip(before, after)],
        "server_cpu": cpu, "client_cpu": [final.ru_utime - usage.ru_utime, final.ru_stime - usage.ru_stime],
        "client_switches": [final.ru_nvcsw - usage.ru_nvcsw, final.ru_nivcsw - usage.ru_nivcsw],
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rivet", required=True)
    ap.add_argument("--probe")
    ap.add_argument("--redis")
    trace = ap.add_mutually_exclusive_group(required=True)
    trace.add_argument("--capture")
    trace.add_argument("--client-probe")
    ap.add_argument("--benchmark", default="redis-benchmark")
    ap.add_argument("--output", required=True, type=Path)
    ap.add_argument("--trace-dir", type=Path)
    ap.add_argument("--server-cpu", type=int, required=True)
    ap.add_argument("--client-cpu", type=int, required=True)
    ap.add_argument("--observer-cpu", type=int, required=True)
    ap.add_argument("--poll-us", type=int, default=300)
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--depths", type=int, nargs="+", default=[1, 16, 64])
    ap.add_argument("--counts", type=int, nargs=3, default=[65536, 262144, 524288])
    args = ap.parse_args()
    args.client_cpus = [args.client_cpu]
    args.connections = 8
    args.client_threads = 1
    if len({args.server_cpu, args.client_cpu, args.observer_cpu}) != 3 or args.output.exists():
        ap.error("Choose three distinct CPUs and a new output path")
    if args.rounds < 1 or any(n <= 0 or n % 64 for n in args.counts):
        ap.error("Use positive counts divisible by 64 and at least one round")
    args.benchmark = binary(args.benchmark)
    if args.capture:
        args.capture = binary(args.capture)
    if args.client_probe:
        args.client_probe = str(Path(args.client_probe).resolve(strict=True))
    paths = {"RIVET": binary(args.rivet)}
    labels = ["RIVET"]
    if args.probe:
        args.server = Path(binary(args.probe))
        labels.append("epoll")
    if args.redis:
        paths["Redis"] = binary(args.redis)
        labels.append("Redis")
    sources = {**paths, "client": args.benchmark, "instrument": args.capture or args.client_probe}
    if args.probe:
        sources["epoll"] = args.server
    info = {
        "kernel": platform.release(), "sha256": {k: checksum(Path(v)) for k, v in sources.items()},
        "cpus": [args.server_cpu, args.client_cpu, args.observer_cpu], "poll_us": args.poll_us,
        "observation": "outgoing_packets" if args.capture else "client_system_calls",
        "benchmark_version": subprocess.check_output([args.benchmark, "--version"], text=True).strip(),
        "rows": [],
    }
    cases = dict(zip((1, 16, 64), args.counts))
    with tempfile.TemporaryDirectory() as tmp:
        directory = args.trace_dir or Path(tmp)
        directory.mkdir(exist_ok=True, parents=True)
        for rnd in range(args.rounds):
            for depth in args.depths:
                for label in labels[rnd % len(labels):] + labels[:rnd % len(labels)]:
                    size, keys = (256, 65536) if depth == 1 else (64, 1024)
                    with stock.participant(args, label, paths) as (proc, port):
                        value = stock.reference_value(args, port, size)
                        marker = bytes(b ^ 255 for b in value)
                        stock.bench(args, port, "SET", keys, size, 65536, 64)
                        for op in ("SET", "GET"):
                            for traced in ([False, True] if (labels.index(label) + rnd) % 2 == 0 else [True, False]):
                                stock.populate(port, keys, marker if op == "SET" else value)
                                avail = canary([args.server_cpu, args.client_cpu])
                                packet_file = directory / f"{label}-{rnd + 1}-{depth}-{op}.bin"
                                capture = None
                                if traced and args.capture:
                                    capture = subprocess.Popen(
                                        ["taskset", "-c", str(args.observer_cpu), args.capture, str(port), str(packet_file)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                    )
                                try:
                                    if capture and capture.stdout.readline().strip() != "READY":
                                        raise RuntimeError("Packet capture failed to bind to loopback")
                                    sample = measured(args, port, op, keys, size, cases[depth], depth, proc.pid,
                                                      packet_file if traced and args.client_probe else None)
                                finally:
                                    if capture:
                                        stats, _ = capture.communicate(timeout=10)
                                        if capture.returncode:
                                            raise RuntimeError(f"Packet capture exited {capture.returncode}: {stats}")
                                after = canary([args.server_cpu, args.client_cpu])
                                if capture:
                                    packets, drops, records = map(int, stats.split())
                                    sample["observer"] = dict(kernel_packets=packets, kernel_drops=drops, data_records=records)
                                if traced:
                                    sample["timeline"] = timeline(packet_file, op, depth, size, bool(args.client_probe))
                                    if not args.trace_dir:
                                        packet_file.unlink()
                                matched = stock.check_state(port, keys, value, marker if op == "SET" else None)
                                expected = keys * (1 - math.exp(-cases[depth] / keys)) * .9 if op == "SET" else keys
                                if matched < expected:
                                    raise RuntimeError(f"Found {matched} stock values, expected at least {expected}")
                                info["rows"].append({
                                    "round": rnd + 1, "label": label, "depth": depth, "op": op,
                                    "traced": traced, "commands": cases[depth], "values_checked": keys,
                                    "matched": matched, "canary_before": avail, "canary_after": after, **sample,
                                })
                                save(args.output, info)
                        print(rnd + 1, depth, label, flush=True)


if __name__ == "__main__":
    main()
