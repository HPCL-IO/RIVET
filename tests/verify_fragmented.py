"""Check pipelined replies across incomplete binary frames and TCP half-close."""

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools/pgo"))
from train import addresses, frame, read_exact, read_resp


def receive(reader, expected):
    actual = read_exact(reader, len(expected))
    if actual != expected:
        raise ValueError(f"expected {expected[:32]!r}, received {actual[:32]!r}")


def exercise(protocol, address, small_segments):
    native = protocol == "RVT"
    key = b"\0key:\xff\r\n/123456789"
    get = frame([b"gEt" if not native else b"GET", key], native)
    ok = b"\x01\0\0\0\x02OK" if native else b"+OK\r\n"

    def put(value):
        return frame([b"SET" if native else b"sEt", key, value], native)

    def bulk(value):
        if native:
            return b"\x04" + len(value).to_bytes(4, "big") + value
        return b"$%d\r\n" % len(value) + value + b"\r\n"

    with socket.socket() as conn, conn.makefile("rb") as reader:
        conn.settimeout(5)
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if small_segments:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1448)
        conn.connect(address)
        if small_segments and conn.getsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG) > 1448:
            raise ValueError("maximum segment size exceeds requested limit")
        if native:
            conn.sendall(b"RVT\x01")
        elif protocol == "RESP3":
            conn.sendall(frame([b"HELLO", b"3"], False))
            read_resp(reader)

        count = 0
        value = b"\xff\r\n\0"
        conn.sendall(put(value))
        receive(reader, ok)
        count += 1
        for split in range(1, len(get)):
            value = b"\xff\r\n\0" + bytes([split])
            conn.sendall(put(value) + get[:split])
            receive(reader, ok)
            conn.sendall(get[split:])
            receive(reader, bulk(value))
            count += 2

        for split in range(1, len(put(value))):
            next_value = bytes([split]) + b"\0\r\n\xff"
            request = put(next_value)
            conn.sendall(get + request[:split])
            receive(reader, bulk(value))
            conn.sendall(request[split:] + get)
            receive(reader, ok + bulk(next_value))
            count += 3
            value = next_value

        for depth in (1, 16, 64, 130):
            wire = bytearray()
            expected = bytearray()
            for index in range(depth):
                value = bytes([index, depth]) * (512 if index % 2 else 4096) + b"\xff"
                wire.extend(put(value) + get)
                expected.extend(ok + bulk(value))
            conn.sendall(wire)
            receive(reader, expected)
            count += 2 * depth

        conn.sendall(get * 33 + put(b"truncated")[:-1])
        conn.shutdown(socket.SHUT_WR)
        receive(reader, bulk(value) * 33)
        if reader.read(1):
            raise ValueError("received a reply for an incomplete final command")
        return count + 33


def check(server, poll_us):
    redis, native = addresses()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(
        TOKIO_WORKER_THREADS="1",
        RIVET_NETWORK_BACKEND="tokio",
        RIVET_NETWORK_POLL_US=str(poll_us),
        RIVET_REDIS_BIND=f"{redis[0]}:{redis[1]}",
        RIVET_NATIVE_BIND=f"{native[0]}:{native[1]}",
    )
    modes = (False, True) if sys.platform == "linux" else (False,)
    with tempfile.TemporaryDirectory() as directory:
        proc = subprocess.Popen([server.resolve()], cwd=directory, env=env)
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
                    time.sleep(0.05)
            for short in modes:
                for protocol in ("RESP2", "RESP3", "RVT"):
                    count = exercise(protocol, native if protocol == "RVT" else redis, short)
                    print(protocol, "poll_us", poll_us, "limited_mss", short, "replies", count)
        finally:
            proc.terminate()
            try:
                status = proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if status and os.name != "nt":
                raise RuntimeError(f"server exited with status {status}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    args = parser.parse_args()
    for budget in (0, 300):
        check(args.server, budget)
