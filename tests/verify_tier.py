"""Exercise cold payloads, bounded hot reads and durable formats on a disposable volume."""

import argparse
import contextlib
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from verify_handoff import port, send


def call(address, *args):
    with socket.create_connection(("127.0.0.1", address), timeout=10) as sock, sock.makefile("rb") as stream:
        return send(sock, stream, *args)


def until(check, child):
    end = time.monotonic() + 20
    while time.monotonic() < end and child.poll() is None:
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(.04)
    raise AssertionError("service did not reach the expected state")


@contextlib.contextmanager
def node(server, root, label, **settings):
    rp, np = port(), port()
    while rp == np:
        np = port()
    tier = root / (label + "-tier")
    tier.mkdir(exist_ok=True)
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_TIER_DIRECTORY=str(tier), RIVET_TIER_MIN_BYTES="4096", RIVET_TIER_HOT_BYTES="16384",
               RIVET_RING_CAPACITY="8", **settings)
    with (root / (label + ".log")).open("w+b") as log:
        child = subprocess.Popen([server], env=env, stdout=log, stderr=log)
        try:
            until(lambda: call(rp, "PING") == b"PONG", child)
            yield rp, child
        except Exception:
            log.flush()
            log.seek(0)
            print(log.read()[-2048:].decode(errors="replace"))
            raise
        finally:
            child.kill()
            child.wait(15)
    assert list(tier.iterdir()) == [], "temporary segments survived process termination"


def stats(rp):
    lines = call(rp, "INFO", "stats").decode().splitlines()
    return {k: int(v) for k, v in (line.split(":",1) for line in lines if line.startswith("rivet_tier_"))}


def check(server, root, previous):
    key = root / "key"
    key.write_bytes(os.urandom(32))
    snapshot = root / "data.rvt"
    journal = root / "data.rvlog"
    settings = dict(RIVET_STORAGE_KEY_FILE=str(key), RIVET_SNAPSHOT=str(snapshot), RIVET_SNAPSHOT_SECONDS="600")
    a, b = os.urandom(16384), os.urandom(16384)
    with node(server, root, "primary", **settings, RIVET_JOURNAL=str(journal), RIVET_FSYNC="always") as (rp, _):
        assert call(rp, "SET", "first", a, "PX", 120000) == b"OK"
        assert call(rp, "SET", "next", b) == b"OK"
        assert call(rp, "RPUSH", "items", a, "tiny", b) == 3
        assert stats(rp)["rivet_tier_records"] >= 4
        assert call(rp, "GET", "first") == a
        first_read = stats(rp)
        assert call(rp, "GET", "first") == a
        assert stats(rp)["rivet_tier_cache_hits"] == first_read["rivet_tier_cache_hits"] + 1
        assert call(rp, "GET", "next") == b
        before = stats(rp)
        assert call(rp, "GET", "first") == a
        assert stats(rp)["rivet_tier_file_reads"] == before["rivet_tier_file_reads"] + 1
        assert stats(rp)["rivet_tier_hot_bytes"] <= 16384
        first_rev = call(rp, "RVGET", "first")
        assert first_rev[2] == a and call(rp, "RVGET", "first") == first_rev
        assert call(rp, "LRANGE", "items", 0, -1) == [a,b"tiny",b]
        assert call(rp, "LPOS", "items", b) == 2
        assert call(rp, "LMOVE", "items", "other", "RIGHT", "LEFT") == b
        assert call(rp, "LREM", "items", 0, a) == 1
        assert call(rp, "LPOP", "other") == b
        assert call(rp, "RPUSH", "persisted_list", a, b) == 2
        assert call(rp, "RESTORE", "restored_list", 0, call(rp, "DUMP", "persisted_list")) == b"OK"
        assert call(rp, "LINDEX", "restored_list", 1) == b
        assert call(rp, "RESTORE", "restored", 0, call(rp, "DUMP", "first")) == b"OK"
        assert call(rp, "GET", "restored") == a
        with node(server, root, "replica", RIVET_STORAGE_KEY_FILE=str(key),
                  RIVET_REPLICAOF=f"127.0.0.1:{rp}") as (other, child):
            until(lambda: call(other, "GET", "first") == a, child)
            assert call(other, "LINDEX", "persisted_list", 1) == b
            assert stats(other)["rivet_tier_records"] >= 3
            assert call(rp, "SETRANGE", "first", 0, b"ABC") == len(a)
            a = b"ABC" + a[3:]
            until(lambda: call(other, "GET", "first") == a, child)
            assert first_rev[1] < call(rp, "RVGET", "first")[1]
        assert call(rp, "SAVE") == b"OK"
        assert call(rp, "SET", "after_snapshot", b) == b"OK"
    for path in (journal, snapshot):
        assert a[100:200] not in path.read_bytes()
    for label, extra in [("snapshot",{}), ("journal",{"RIVET_JOURNAL":str(journal)})]:
        with node(server, root, label, **settings, **extra) as (rp,_):
            assert call(rp, "GET", "first") == a and 0 < call(rp,"PTTL","first") <= 120000
            assert call(rp, "LINDEX", "persisted_list", 1) == b
            assert call(rp, "GET", "after_snapshot") == (b if extra else None)
            assert stats(rp)["rivet_tier_records"] >= 3
            assert stats(rp)["rivet_tier_spill_failures"] == stats(rp)["rivet_tier_read_errors"] == 0
    if previous:
        for label, extra in [("old-snapshot",{}), ("old-journal",{"RIVET_JOURNAL":str(journal)})]:
            with node(previous, root, label, **settings, **extra) as (rp,_):
                assert call(rp,"GET","first") == a and call(rp,"LINDEX","persisted_list",1) == b
                assert call(rp,"GET","after_snapshot") == (b if extra else None)
        with node(previous, root, "old-writer", **settings) as (rp,_):
            assert call(rp,"SET","old_key",b) == b"OK" and call(rp,"SAVE") == b"OK"
        with node(server, root, "new-reader", **settings) as (rp,_):
            assert call(rp,"GET","old_key") == b and stats(rp)["rivet_tier_records"] > 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--previous-server", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=args.directory) as root:
        check(args.server.resolve(), Path(root), args.previous_server)
    print("SSD placement, bounded hot reads, TTL, revisions, recovery and replication passed")
