"""Measure resident memory after fully verified rewrites of a string keyspace."""

import argparse
import json
import os
import random
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from compare_linux_processes import digest, free_ports, process_memory


def frame(*fields):
    return b"*%d\r\n" % len(fields) + b"".join(
        b"$%d\r\n" % len(field) + field + b"\r\n" for field in fields
    )


def key(index):
    return f"key:{index:012d}".encode()


def value(index, size, version):
    return index.to_bytes(4, "big") + bytes([version]) + b"\xaa" * (size - 5)


def rewrite(sock, reader, keys, size, version):
    order = list(range(keys))
    random.Random(5431 + version).shuffle(order)
    for offset in range(0, keys, 64):
        batch = order[offset:offset + 64]
        sock.sendall(b"".join(frame(b"SET", key(i), value(i, size, version)) for i in batch))
        for _ in batch:
            if reader.readline() != b"+OK\r\n":
                raise ValueError("SET failed")
    for offset in range(0, keys, 64):
        batch = order[offset:offset + 64]
        sock.sendall(b"".join(frame(b"GET", key(i)) for i in batch))
        for i in batch:
            if reader.readline() != b"$%d\r\n" % size or reader.read(size + 2) != value(i, size, version) + b"\r\n":
                raise ValueError(f"wrong value for key {i} after rewrite {version}")
    sock.sendall(frame(b"DBSIZE"))
    if reader.readline() != b":%d\r\n" % keys:
        raise ValueError("unexpected final database size")


def measure(binary, keys):
    resp, native = free_ports(2)
    environment = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    environment.update(TOKIO_WORKER_THREADS="1", RIVET_REDIS_BIND=f"127.0.0.1:{resp}",
                       RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "server.log"
        with path.open("wb") as log:
            child = subprocess.Popen([binary], cwd=directory, env=environment, stderr=log)
        try:
            deadline = time.monotonic() + 15
            while "ready." not in path.read_text():
                if child.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(f"server startup failed: {path.read_text()}")
                time.sleep(0.05)
            samples = []
            with socket.create_connection(("127.0.0.1", resp), 10) as sock, sock.makefile("rb") as reader:
                for version, size in enumerate((256, 256, 32, 256)):
                    rewrite(sock, reader, keys, size, version)
                    samples.append(dict(value_bytes=size, verified_keys=keys, **process_memory(child.pid)))
        finally:
            child.terminate()
            try:
                status = child.wait(10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
            if status:
                raise RuntimeError(f"server exited with {status}: {path.read_text()}")
    return dict(server_sha256=digest(binary), samples=samples)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("servers", nargs="+", type=Path, help="ordered Linux executables, e.g. A B B A")
    parser.add_argument("--keys", default=65536, type=int)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if not 0 < args.keys <= 2**32:
        parser.error("--keys must be between 1 and 2^32")
    results = [measure(path.resolve(), args.keys) for path in args.servers]
    args.out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
