"""Exercise strings, collections, scripts and typed batches through four local protocols."""

import argparse
import json
import os
import random
import signal
import socket
import struct
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

OPCODES = {
    b"PING": 1,
    b"GET": 2,
    b"SET": 3,
    b"DEL": 4,
    b"EXISTS": 5,
    b"MGET": 6,
    b"INCR": 9,
    b"TTL": 15,
    b"HSET": 19,
    b"HGET": 20,
    b"EVAL": 41,
    b"LPUSH": 83,
    b"LPOP": 87,
    b"ZADD": 105,
    b"ZRANGE": 112,
}


def command(rng, index):
    choice = rng.randrange(100)
    suffix = str(int(rng.random() ** 2 * 2357)).encode()
    key = b"app:" + suffix
    field = str(rng.randrange(37)).encode()
    value = bytes([48 + index % 47]) * (7, 23, 57, 113, 241)[index % 5]
    if choice < 22:
        return [b"SET", key, value]
    if choice < 46:
        return [b"GET", key]
    if choice < 55:
        return [b"HSET", b"hash:" + suffix, field, value]
    if choice < 65:
        return [b"HGET", b"hash:" + suffix, field]
    if choice < 70:
        return [b"INCR", b"counter:" + suffix]
    if choice < 75:
        return [b"MGET", key, b"app:3", b"app:83", b"app:1979"]
    if choice < 80:
        return [b"EXISTS", key, b"app:39"]
    if choice < 84:
        return [b"ZADD", b"scores", field, suffix]
    if choice < 88:
        return [b"ZRANGE", b"scores", b"0", b"3", b"WITHSCORES"]
    if choice < 91:
        return [b"LPUSH", b"list:" + suffix, value]
    if choice < 94:
        return [b"LPOP", b"list:" + suffix]
    if choice < 96:
        return [b"DEL", key]
    if choice < 98:
        return [b"TTL", key]
    if choice == 98:
        return [b"EVAL", b"return redis.call('GET',KEYS[1])", b"1", key]
    return [b"PING"]


def frame(args, native):
    if native:
        header = struct.pack(">BH", OPCODES[args[0]], len(args) - 1)
        return header + b"".join(struct.pack(">I", len(arg)) + arg for arg in args[1:])
    return b"*%d\r\n" % len(args) + b"".join(
        b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in args
    )


def read_exact(reader, size):
    data = reader.read(size)
    if len(data) != size:
        raise EOFError("incomplete server reply")
    return data


def read_resp(reader):
    tag = read_exact(reader, 1)
    line = reader.readline()
    if not line.endswith(b"\r\n"):
        raise EOFError("incomplete RESP line")
    if tag in (b"$", b"="):
        size = int(line)
        if size >= 0:
            read_exact(reader, size)
            if read_exact(reader, 2) != b"\r\n":
                raise ValueError("invalid RESP bulk string")
    elif tag in (b"*", b"~", b"%", b">"):
        for _ in range(int(line) * (2 if tag == b"%" else 1)):
            read_resp(reader)
    elif tag not in (b"+", b":", b"_", b",", b"#"):
        raise ValueError(f"unexpected RESP reply {tag!r} {line!r}")


def read_rvt(reader):
    tag = read_exact(reader, 1)[0]
    if tag == 0:
        return
    if tag == 3:
        read_exact(reader, 8)
        return
    if tag not in (1, 2, 4, 5, 6, 7, 8):
        raise ValueError(f"unknown RVT reply tag {tag}")
    size = int.from_bytes(read_exact(reader, 4), "big")
    if tag in (1, 2, 4):
        data = read_exact(reader, size)
        if tag == 2:
            raise ValueError(f"RVT error {data!r}")
        return
    for _ in range(size * (2 if tag == 6 else 1)):
        read_rvt(reader)


def exercise(protocol, address, batches):
    rng = random.Random(73391)
    counts = Counter()
    native = protocol == "RVT"
    consume = read_rvt if native else read_resp
    with (
        socket.create_connection(address, timeout=20) as conn,
        conn.makefile("rb") as reader,
    ):
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if native:
            conn.sendall(b"RVT\x01")
        if protocol == "RESP3":
            conn.sendall(frame([b"HELLO", b"3"], False))
            read_resp(reader)
        index = 0
        for batch in range(batches):
            depth = (3, 11, 1, 27, 6)[batch % 5]
            wire = bytearray()
            for _ in range(depth):
                index += 1
                args = command(rng, index)
                counts[args[0].decode()] += 1
                wire.extend(frame(args, native))
            conn.sendall(wire)
            for _ in range(depth):
                consume(reader)
    return counts


def typed(address, batches):
    """Train one atomic write or read per exchange and check all revisions."""
    revisions = {}
    counts = Counter()
    epoch = None
    with (
        socket.create_connection(address, timeout=20) as conn,
        conn.makefile("rb") as reader,
    ):
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        conn.sendall(b"RVT\x02")
        for batch in range(batches):
            pair = batch // 2
            write = batch % 2 == 0
            depth = (3, 11, 1, 27, 6)[pair % 5]
            body = bytearray()
            expected = bytearray()
            for offset in range(depth):
                n = (pair * 13 + offset) % 2048
                key = b"typed:\0" + struct.pack(">H", n)
                value = struct.pack(">IH", pair, n) * (1, 4, 12, 100, 150)[n % 5]
                blob = struct.pack(">I", len(value)) + value
                body += struct.pack(">BBI", 2 if write else 1, 0, len(key)) + key
                if write:
                    body += blob
                    revisions[n] = counts["PUT"] + offset + 1
                expected += struct.pack(">QB", revisions[n], 2 if write else 1)
                if not write:
                    expected += blob
            counts["PUT" if write else "GET"] += depth
            conn.sendall(struct.pack(">IQHBBHH", 20 + len(body), batch, 9, 2, 0, 0, depth) + body)
            size, ident, status, length = struct.unpack(">IQHH", read_exact(reader, 16))
            if (status or ident != batch or not 1 <= length <= 128
                    or size != 18 + length + len(expected)):
                raise RuntimeError("invalid RVT/2 training header")
            current = read_exact(reader, length)
            if epoch is None:
                epoch = current
            if current != epoch or read_exact(reader, 2 + len(expected)) != struct.pack(">H", depth) + expected:
                raise RuntimeError("incorrect RVT/2 outcome or revision")
    return counts


def addresses():
    with socket.socket() as redis, socket.socket() as native:
        redis.bind(("127.0.0.1", 0))
        native.bind(("127.0.0.1", 0))
        return redis.getsockname(), native.getsockname()


def train(server, raw, batches):
    redis, native = addresses()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(
        LLVM_PROFILE_FILE=str(raw.resolve() / "server-%m-%p.profraw"),
        TOKIO_WORKER_THREADS="2",
        RIVET_NETWORK_BACKEND="tokio",
        RIVET_REDIS_BIND=f"{redis[0]}:{redis[1]}",
        RIVET_NATIVE_BIND=f"{native[0]}:{native[1]}",
    )
    with tempfile.TemporaryDirectory() as directory:
        proc = subprocess.Popen([server.resolve()], env=env, cwd=directory)
        try:
            deadline = time.monotonic() + 10
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited with status {proc.returncode}")
                try:
                    with socket.create_connection(redis, timeout=1):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)
            totals = {
                protocol: exercise(protocol, address, batches)
                for protocol, address in (
                    ("RESP2", redis),
                    ("RESP3", redis),
                    ("RVT", native),
                )
            }
            totals['RVT/2'] = typed(native, batches)
            return totals
        finally:
            proc.send_signal(signal.SIGTERM)
            try:
                status = proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if status:
                raise RuntimeError(f"server exited with status {status}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("raw", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    args.raw.mkdir(parents=True, exist_ok=True)
    totals = train(args.server, args.raw, 15 if args.smoke else 4500)
    args.report.write_text(json.dumps(totals, indent=2) + "\n", encoding="utf-8")
    print(sum(sum(counts.values()) for counts in totals.values()), "validated replies")


if __name__ == "__main__":
    main()
