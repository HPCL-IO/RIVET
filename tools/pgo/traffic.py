"""Train a dedicated worker on interleaved pipelines and check the complete keyspace."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import signal
import socket
import subprocess
import tempfile
import time

from train import addresses, frame, read_exact


def bulk(data):
    if data is None:
        return b"$-1\r\n"
    return b"$%d\r\n" % len(data) + data + b"\r\n"


def workload(address, clients=7, groups=1500):
    rng = random.Random(99846)
    counts = {"SET": 0, "GET": 0, "MISS": 0}
    ordered = {}
    with ExitStack() as stack:
        pairs = []
        for n in range(clients):
            client = stack.enter_context(socket.create_connection(address, 10))
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            reader = stack.enter_context(client.makefile("rb"))
            pairs.append((client, reader))
        for group in range(groups):
            expected = []
            for index, (client, reader) in enumerate(pairs):
                batch = bytearray()
                replies = bytearray()
                depth = (1, 4, 9, 18, 37, 71)[(group + index) % 6]
                write = group < 40 or (group + index) % 5 < 2
                for i in range(depth):
                    offset = rng.randrange(311 if group < 150 else 3851)
                    key = b"store:%d:%08x" % (index, offset)
                    if write:
                        data = rng.randbytes((11, 31, 60, 75, 132, 296, 1028)[(group + i) % 7])
                        ordered[key] = data
                        batch += frame([b"SET", key, data], False)
                        replies += b"+OK\r\n"
                        counts["SET"] += 1
                    else:
                        batch += frame([b"GET", key], False)
                        replies += bulk(ordered.get(key))
                        counts["GET"] += 1
                        counts["MISS"] += int(key not in ordered)
                client.sendall(batch)
                expected.append((reader, replies))
            for reader, expected_bytes in expected:
                if read_exact(reader, len(expected_bytes)) != expected_bytes:
                    raise ValueError("response bytes did not match")
        keys = list(ordered)
        rng.shuffle(keys)
        client, reader = pairs[0]
        for offset in range(0, len(keys), 29):
            batch = keys[offset:offset + 29]
            client.sendall(b"".join(frame([b"GET", k], False) for k in batch))
            replies = b"".join(bulk(ordered[k]) for k in batch)
            if read_exact(reader, len(replies)) != replies:
                raise ValueError("final data set did not match")
    counts["final_reads"] = len(keys)
    return counts


def run(server, directory):
    (directory / "raw").mkdir(parents=True)
    resp, native = addresses()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(LLVM_PROFILE_FILE=str(directory / "raw/single-%p.profraw"),
               TOKIO_WORKER_THREADS="1", RIVET_NETWORK_POLL_US="300",
               RIVET_REDIS_BIND=f"{resp[0]}:{resp[1]}", RIVET_NATIVE_BIND=f"{native[0]}:{native[1]}")
    with tempfile.TemporaryDirectory() as tmp:
        proc = subprocess.Popen([server], env=env, cwd=tmp)
        try:
            deadline = time.monotonic() + 10
            while True:
                if proc.poll() is not None:
                    raise RuntimeError("server exited")
                try:
                    with socket.create_connection(resp, 1):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.02)
            results = workload(resp)
        finally:
            proc.send_signal(signal.SIGTERM)
            try:
                status = proc.wait(30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if status:
                raise RuntimeError("training server did not exit successfully")
        print(results)
        (directory / "commands.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    run(args.server.resolve(), args.output.resolve())
