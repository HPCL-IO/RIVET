"""Exercise partition routing, worker placement, binary batches and admission control."""

import argparse
import concurrent.futures
import contextlib
import io
import os
from pathlib import Path
import re
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time


def blob(value):
    return struct.pack(">I", len(value)) + value


def frame(seq, db, kind, body):
    return struct.pack(">IQHBB", 16 + len(body), seq, db, kind, 0) + body


def item(tag, key, payload=b"", expected=None):
    return bytes((tag, int(expected is not None))) + (
        struct.pack(">Q", expected) if expected is not None else b""
    ) + blob(key) + payload


def batch(seq, db, *items, epoch=b""):
    return frame(seq, db, 2, struct.pack(">HH", len(epoch), len(items)) + epoch + b"".join(items))


def auth(seq, password, user=b"default"):
    return frame(seq, 0, 1, blob(user) + blob(password))


def exact(sock, size):
    result = bytearray()
    while len(result) < size:
        piece = sock.recv(size - len(result))
        if not piece:
            raise EOFError("native connection closed")
        result.extend(piece)
    return bytes(result)


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.socket.sendall(b"RVT\x02")

    def __enter__(self):
        return self

    def __exit__(self, *unused):
        self.socket.close()

    def read(self, sequence):
        size = struct.unpack(">I", exact(self.socket, 4))[0]
        assert 16 <= size <= 16 << 20, size
        body = io.BytesIO(exact(self.socket, size - 4))
        ident, error, flags, epoch_len = struct.unpack(">QBBH", body.read(12))
        assert ident == sequence and flags == 0
        epoch = body.read(epoch_len)
        if error:
            result = struct.unpack(">IB", body.read(5))
        else:
            result = []
            for _ in range(struct.unpack(">H", body.read(2))[0]):
                revision, tag = struct.unpack(">QB", body.read(9))
                value = None
                if tag == 1:
                    value = body.read(struct.unpack(">I", body.read(4))[0])
                elif tag == 4:
                    value = struct.unpack(">q", body.read(8))[0]
                elif tag == 5:
                    value = struct.unpack(">d", body.read(8))[0]
                else:
                    assert tag in (0, 2, 3)
                result.append((revision, tag, value))
        assert not body.read(1)
        return epoch, result

    def request(self, packet):
        self.socket.sendall(packet)
        return self.read(struct.unpack_from(">Q", packet, 4)[0])


def stop(proc):
    if proc.poll() is None:
        if os.name == "nt":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.terminate()
    assert proc.wait(10) == 0


@contextlib.contextmanager
def service(binary, directory, label, allowed_cpus=None, **settings):
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_NATIVE_BIND="127.0.0.1:0", RIVET_NATIVE_TIMEOUT_SECONDS="4")
    env.update(settings)
    path = directory / f"{label}.log"
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    with path.open("wb") as log:
        set_affinity = None if allowed_cpus is None else lambda: os.sched_setaffinity(0, allowed_cpus)
        proc = subprocess.Popen([str(binary)], stderr=log, stdout=log, env=env,
                                creationflags=flags, preexec_fn=set_affinity)
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                text = path.read_text(errors="replace")
                ready = re.search(r"ready on 127\.0\.0\.1:(\d+)", text)
                if ready:
                    break
                if proc.poll() is not None:
                    raise RuntimeError(text)
                time.sleep(0.02)
            else:
                raise TimeoutError(text)
            yield proc, int(ready[1]), text
            stop(proc)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(5)


def placements(proc, text, workers, off):
    found = re.findall(r"worker=(\d+) node=(\w+) cpu=(\w+)", text)
    assert len(found) == workers
    if off:
        assert all(node == cpu == "unbound" for _, node, cpu in found)
    pinned = [(idx, node, cpu) for idx, node, cpu in found if cpu != "unbound"]
    assert len({cpu for _, _, cpu in pinned}) == len(pinned)
    if sys.platform.startswith("linux"):
        threads = {p.joinpath("comm").read_text().strip(): int(p.name)
                   for p in Path(f"/proc/{proc.pid}/task").iterdir()}
        inline = "mode=inline" in text
        assert inline == (workers == 1 and len(os.sched_getaffinity(proc.pid)) == 1)
        assert len([name for name in threads if name.startswith("rivet-shard-")]) == (0 if inline else workers)
        for idx, node, cpu in pinned:
            tid = proc.pid if inline else threads[f"rivet-shard-{idx}"]
            assert os.sched_getaffinity(tid) == {int(cpu)}
            assert Path(f"/sys/devices/system/node/node{node}/cpu{cpu}").exists()
    return len(pinned), len({node for _, node, _ in pinned})


def partitions(port, password):
    key = b"\x00partition\xff"
    value = b"\xff\x00" * 50000
    with Client(port) as c:
        assert c.request(batch(1, 500))[1] == (0xffffffff, 10)
        assert c.request(auth(2, password, b"wrong"))[1] == (0xffffffff, 10)
        assert c.request(auth(3, password)) == (b"", [])
        c.socket.sendall(batch(4, 500, item(2, key, blob(value))) + batch(5, 65535, item(1, key)))
        left, first = c.read(4)
        right, second = c.read(5)
        assert len(left) == len(right) == 16 and left != right
        assert first == [(1, 2, None)] and second == [(0, 0, None)]
        assert c.request(batch(6, 500, item(1, key), epoch=left)) == (left, [(1, 1, value)])
        assert c.request(batch(7, 500, item(2, key, blob(b"discard")),
                               item(3, key, expected=99), epoch=left))[1] == (1, 3)
        assert c.request(batch(8, 500, item(1, key)))[1] == [(1, 1, value)]
        assert c.request(batch(9, 65535, item(1, key), epoch=left))[1] == (0xffffffff, 3)
        assert c.request(batch(10, 12345))[1] == (0xffffffff, 8)
        vector = struct.pack("<17f", *range(17))
        signs = struct.pack("<17f", *[(-1) ** n for n in range(17)])
        outcomes = c.request(batch(30, 500, item(2, key, blob(vector), expected=1),
                                   item(5, key, blob(signs)), item(3, key, expected=2),
                                   item(1, key), epoch=left))
        assert outcomes == (left, [(2, 2, None), (2, 5, 8.0), (3, 3, None), (0, 0, None)])
        assert c.request(auth(11, b"other"))[1] == (0xffffffff, 10)
        assert c.request(batch(12, 500))[1] == (0xffffffff, 10)

    def increment(task):
        db = (500, 65535)[task % 2]
        with Client(port) as c:
            assert c.request(auth(0, password))[1] == []
            ids = range(1, 33)
            c.socket.sendall(b"".join(batch(i, db, item(4, b"counter", struct.pack(">q", 1))) for i in ids))
            return db, [c.read(i)[1][0][2] for i in ids]

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        totals = {500: [], 65535: []}
        for db, values in pool.map(increment, range(6)):
            totals[db].extend(values)
        assert all(sorted(numbers) == list(range(1, 97)) for numbers in totals.values())
    return left


def verify(binary, directory):
    password = b"native\x00file\xff"
    secret = directory / "password.bin"
    secret.write_bytes(password + b"\r\n")
    workers = min(2, len(os.sched_getaffinity(0))) if hasattr(os, "sched_getaffinity") else 2
    settings = dict(RIVET_NATIVE_WORKERS=str(workers), RIVET_NATIVE_DATABASES="2",
                    RIVET_PASSWORD_FILE=str(secret), RIVET_PASSWORD="ignored")
    with service(binary, directory, "auto", **settings) as (proc, port, text):
        pinned, nodes = placements(proc, text, workers, False)
        pinned_cpu = re.search(r" cpu=(\d+)", text)
        original = partitions(port, password)
        with socket.create_connection(("127.0.0.1", port)) as idle:
            idle.sendall(b"RV")
            stop(proc)
    if pinned and sys.platform.startswith("linux"):
        cpu = int(pinned_cpu[1])
        with service(binary, directory, "restricted", allowed_cpus={cpu},
                     **dict(settings, RIVET_NATIVE_WORKERS="1", RIVET_NATIVE_NUMA="required")) as (proc, port, text):
            assert placements(proc, text, 1, False) == (1, 1)
            assert "mode=inline" in text
            assert int(re.search(r" cpu=(\d+)", text)[1]) == cpu
            assert partitions(port, password) != original
    with service(binary, directory, "portable", **settings, RIVET_NATIVE_NUMA="off") as (proc, port, text):
        placements(proc, text, workers, True)
        with Client(port) as c:
            assert c.request(auth(22, password))[1] == []
            assert c.request(batch(23, 500, epoch=original))[1] == (0xffffffff, 3)
            assert c.request(batch(24, 500, item(1, b"counter")))[1] == [(0, 0, None)]
    with service(binary, directory, "admission", RIVET_NATIVE_INFLIGHT="1",
                 RIVET_NATIVE_NUMA="off", RIVET_NATIVE_WORKERS="1") as (proc, port, text):
        placements(proc, text, 1, True)
        with Client(port) as first:
            packet = batch(25, 7, item(2, b"held", blob(b"ok")))
            first.socket.sendall(packet[:16])
            deadline = time.monotonic() + 3
            while True:
                with Client(port) as other:
                    if other.request(batch(26, 7))[1] == (0xffffffff, 8):
                        break
                assert time.monotonic() < deadline
                time.sleep(0.01)
            first.socket.sendall(packet[16:])
            assert first.read(25)[1] == [(1, 2, None)]
            assert first.request(batch(27, 7, item(1, b"held")))[1] == [(1, 1, b"ok")]
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    refused = subprocess.run([str(binary)], capture_output=True, timeout=5,
                             env=dict(env, RIVET_NATIVE_BIND="0.0.0.0:0"), check=False)
    assert refused.returncode != 0 and b"requires RIVET_PASSWORD" in refused.stderr
    print(f"Observed {workers} owner threads, {pinned} pinned on {nodes} Linux memory nodes. "
          "Binary batches, rollback, database epochs, authentication, concurrent writers, "
          "capacity recovery, portable placement and graceful shutdown passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
