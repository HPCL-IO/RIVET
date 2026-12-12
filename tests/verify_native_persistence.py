"""Exercise the standalone server's durable mode with private files and OS processes."""

import argparse
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import signal
import struct
import subprocess
import tempfile
import time

from verify_native_topology import Client, batch, blob, item


DB = 49157
OTHER = 9
MISSING = (0, 0, None)
GLOBAL = 0xffffffff


def put(key, value, expected=None):
    return item(2, key, blob(value), expected=expected)


def add(key, value):
    return item(4, key, struct.pack(">q", value))


def config(directory, workers=2, ring=3, checkpoint=1 << 24, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_NATIVE_BIND="127.0.0.1:0", RIVET_NATIVE_WORKERS=str(workers),
               RIVET_NATIVE_NUMA="off", RIVET_RING_CAPACITY=str(ring),
               RIVET_NATIVE_CHECKPOINT_BYTES=str(checkpoint), **extra)
    if directory is not None:
        env["RIVET_NATIVE_DATA_DIR"] = str(directory)
    return env


def reject(exe, directory, message, **settings):
    proc = subprocess.run([exe], env=config(directory, **settings), capture_output=True, timeout=10)
    assert proc.returncode and b"ready on" not in proc.stderr and message in proc.stderr, proc.stderr


@contextmanager
def running(exe, directory, file_limit=None, **settings):
    def limit():
        import resource
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (file_limit, file_limit))

    with tempfile.TemporaryDirectory() as logs, (Path(logs) / "server.log").open("wb") as log:
        proc = subprocess.Popen([exe], env=config(directory, **settings), stdout=log, stderr=log,
                                preexec_fn=limit if file_limit is not None else None)
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                diagnostic = Path(log.name).read_bytes()
                match = re.search(rb"ready on 127\.0\.0\.1:(\d+)", diagnostic)
                if match:
                    break
                if proc.poll() is not None:
                    raise RuntimeError(diagnostic)
                time.sleep(0.015)
            else:
                raise TimeoutError(diagnostic)
            yield int(match[1])
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=8)


def snapshot_and_tail(path):
    data = path.read_bytes()
    header = data[:54]
    assert header.startswith(b"RVNDB\x01\r\n")
    assert hashlib.sha256(header).digest() == data[54:86]
    db, epoch, revision, rows, count, ring = struct.unpack(">H16sQQQI", header[8:])
    cursor = 86
    events = []
    for i in range(rows + count):
        version, ks, vs = struct.unpack_from(">QII", data, cursor)
        cursor += 16
        key = data[cursor:cursor + ks]
        cursor += ks
        value = None
        if vs != 0xffffffff:
            value = data[cursor:cursor + vs]
            cursor += vs
        if i >= rows:
            events.append((version, key, value))
    assert hashlib.sha256(header + data[86:cursor]).digest() == data[cursor:cursor + 32]
    cursor += 32
    frames = []
    end = revision
    while cursor < len(data):
        start = cursor
        record = data[cursor:cursor + 24]
        mark, before, after, size = struct.unpack(">4sQQI", record)
        assert mark == b"TXN1" and before == end and after > before
        assert hashlib.sha256(epoch + record).digest() == data[cursor + 24:cursor + 56]
        payload = data[cursor + 56:cursor + 56 + size]
        cursor += 56 + size
        assert hashlib.sha256(epoch + record + payload).digest() == data[cursor:cursor + 32]
        assert struct.unpack_from(">H", payload, 12)[0] == db and payload[14] == 2
        cursor += 32
        frames.append((start, cursor))
        end = after
    return data, epoch, ring, events, frames


def live(exe, directory):
    key = b"\xff\x00key"
    value = bytes(range(256)) * 200
    file = directory / f"db-{DB:05}.rvn"
    with running(exe, directory) as port, Client(port) as c:
        reject(exe, directory, b"storage lock", workers=3)
        epoch, response = c.request(batch(1, DB, put(key, value), add(b"n", -4)))
        assert response == [(1, 2, None), (2, 4, -4)] and len(epoch) == 16
        other, outcome = c.request(batch(2, OTHER, put(b"separate", b"other")))
        assert epoch != other and outcome == [(1, 2, None)]
        before = file.stat().st_size
        assert c.request(batch(3, DB, put(key, b"bad"), item(3, b"n", expected=99), epoch=epoch))[1] == (1, 3)
        assert c.request(batch(4, DB, item(3, b"absent")))[1] == [MISSING]
        assert c.request(batch(5, DB, item(1, key)))[1] == [(1, 1, value)]
        assert file.stat().st_size == before
        assert c.request(batch(6, DB, put(key, b"new", expected=1), add(b"n", 5), epoch=epoch))[1] == [
            (3, 2, None), (4, 4, 1)]
        assert c.request(batch(7, DB, put(b"scratch", b"x"), item(3, b"scratch"),
                               put(b"last", value)))[1] == [(5, 2, None), (6, 3, None), (7, 2, None)]
    with running(exe, directory, workers=3) as port, Client(port) as c:
        assert c.request(batch(8, OTHER, item(1, b"separate"), epoch=other)) == (other, [(1, 1, b"other")])
        assert c.request(batch(9, DB, item(1, key), item(1, b"n"), item(1, b"last"),
                               item(1, b"scratch"), epoch=epoch)) == (
                                   epoch, [(3, 1, b"new"), (4, 1, b"1"), (7, 1, value), MISSING])
    reject(exe, directory, b"stored database count", RIVET_NATIVE_DATABASES="1")
    data, saved, ring, events, frames = snapshot_and_tail(file)
    assert saved == epoch and ring == 3 and events == [] and len(frames) == 3
    return file, data, epoch, frames


def damage(exe, scratch, file, data, epoch, frames):
    scratch.mkdir()
    copy = scratch / file.name
    start, end = frames[-1]
    for cut in (1, 4, 23, 55, 56, 1024, end - start - 1):
        copy.write_bytes(data[:start + cut])
        with running(exe, scratch) as port, Client(port) as c:
            assert copy.stat().st_size == start
            assert c.request(batch(10, DB, item(1, b"last"), item(1, b"n"), epoch=epoch))[1] == [
                MISSING, (4, 1, b"1")]
            assert c.request(batch(11, DB, put(b"repair", b"ok"), epoch=epoch))[1] == [(5, 2, None)]
        with running(exe, scratch) as port, Client(port) as c:
            assert c.request(batch(12, DB, item(1, b"repair")))[1] == [(5, 1, b"ok")]
    for i in (0, 40, 60, 90, frames[0][0], start + 20, start + 28, start + 60, end - 1):
        altered = bytearray(data)
        altered[i] ^= 0x20
        copy.write_bytes(altered)
        reject(exe, scratch, b"cannot recover native database")
        assert copy.read_bytes() == altered
    copy.write_bytes(data[:frames[1][0]] + data[start:])
    reject(exe, scratch, b"invalid journal sequence")
    copy.write_bytes(data[:70])
    reject(exe, scratch, b"cannot recover native database")


def compaction(exe, directory, file, epoch):
    with running(exe, directory, workers=4, ring=8, checkpoint=256) as port, Client(port) as c:
        _, _, capacity, events, frames = snapshot_and_tail(file)
        assert capacity == 8 and [event[0] for event in events] == [5, 6, 7] and not frames
        assert events[:2] == [(5, b"scratch", b"x"), (6, b"scratch", None)]
        for i in range(24):
            value = bytes([i]) * 8192
            assert c.request(batch(i + 20, DB, put(b"rolling", value), epoch=epoch))[1] == [(i + 8, 2, None)]
        assert file.stat().st_size < 24 * 8192
    with running(exe, directory, workers=1, ring=2) as port, Client(port) as c:
        assert c.request(batch(60, DB, item(1, b"rolling"), epoch=epoch))[1] == [(31, 1, value)]
        _, _, capacity, events, frames = snapshot_and_tail(file)
        assert capacity == 2 and [e[0] for e in events] == [30, 31] and not frames
    with running(exe, directory, workers=2, ring=12) as port, Client(port) as c:
        assert c.request(batch(61, DB, item(1, b"rolling"), epoch=epoch))[1] == [(31, 1, value)]
        assert [e[0] for e in snapshot_and_tail(file)[3]] == [30, 31]


def unavailable(client, packet):
    try:
        result = client.request(packet)
    except (EOFError, ConnectionError):
        return
    raise AssertionError(f"storage error received an acknowledgment: {result!r}")


def fail_io(exe, directory):
    with running(exe, directory, checkpoint=1) as port, Client(port) as c:
        epoch, _ = c.request(batch(80, DB, put(b"kept", b"value")))
        staging = directory / f"db-{DB:05}.pending"
        staging.mkdir()
        unavailable(c, batch(81, DB, put(b"lost", b"x")))
        with Client(port) as other:
            assert other.request(batch(82, DB, item(1, b"kept")))[1] == (GLOBAL, 9)
            assert other.request(batch(83, OTHER, put(b"other", b"ok")))[1] == [(1, 2, None)]
        staging.rmdir()
    with running(exe, directory) as port, Client(port) as c:
        assert c.request(batch(84, DB, item(1, b"lost"), item(1, b"kept"), epoch=epoch))[1] == [
            MISSING, (1, 1, b"value")]
    if os.name == "posix" and hasattr(signal, "SIGXFSZ"):
        with running(exe, directory, file_limit=8192) as port, Client(port) as c:
            unavailable(c, batch(85, DB, put(b"partial", b"z" * 32000)))
        with running(exe, directory) as port, Client(port) as c:
            assert c.request(batch(86, DB, item(1, b"partial"), item(1, b"kept"), epoch=epoch))[1] == [
                MISSING, (1, 1, b"value")]


def interrupted_pipeline(exe, directory):
    count = 40
    with running(exe, directory, checkpoint=512) as port:
        client = Client(port)
        try:
            payloads = [bytes([i]) * 4096 for i in range(1, count + 1)]
            client.socket.sendall(b"".join(
                batch(i, DB, put(b"a", data), put(b"b", data), add(b"count", 1))
                for i, data in enumerate(payloads, 1)
            ))
            for i in range(1, 6):
                assert client.read(i)[1] == [(3*i-2, 2, None), (3*i-1, 2, None), (3*i, 4, i)]
        finally:
            client.socket.close()
    with running(exe, directory, workers=3) as port, Client(port) as c:
        _, rows = c.request(batch(100, DB, item(1, b"count"), item(1, b"a"), item(1, b"b")))
        n = int(rows[0][2])
        assert 5 <= n <= count
        assert rows == [(3*n, 1, str(n).encode()), (3*n-2, 1, payloads[n-1]), (3*n-1, 1, payloads[n-1])]


def verify(exe, root):
    directory = root / "nested" / "primary"
    file, data, epoch, frames = live(exe, directory)
    damage(exe, root / "damage", file, data, epoch, frames)
    compaction(exe, directory, file, epoch)
    fail_io(exe, root / "failure")
    interrupted_pipeline(exe, root / "pipeline")
    print("Durable binary batches, fsync publication, OS lock, crash recovery with new owners, "
          "seven torn tails, corruption rejection, compaction, history resizing and storage faults passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
