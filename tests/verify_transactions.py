"""Verify revision guards, rollback, and fencing with concurrent TCP clients."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import random
import tempfile
import threading
import time

import redis
from verify_network import port, process, wait_for


def fails(call, text):
    try:
        call()
    except redis.ResponseError as e:
        assert text in str(e), e
        return
    raise AssertionError(f"expected {text}")


def transactions(rp, seed):
    def connect():
        return redis.Redis(port=rp, protocol=2, single_connection_client=True, socket_timeout=5)

    with connect() as client, connect() as watcher:
        cmd = client.execute_command
        client.set("base", "original", px=120000)
        epoch, rev, value = cmd("RVGET", "base")
        assert value == b"original"
        deadline = client.pexpiretime("base")
        assert cmd("RVVALIDATE", epoch, "base", rev, "absent", 0) == [1, 1]
        assert cmd("RVVALIDATE", "another", "base", rev) == [0]
        watcher.execute_command("WATCH", "base")
        cmd("MULTI", "ROLLBACK")
        cmd("SET", "base", "bad")
        for i in range(20):
            cmd("SET", f"temporary:{i}", i)
        cmd("COPY", "base", "copied", "DB", 1)
        cmd("HSET", "base", "field", "value")
        fails(lambda: cmd("EXEC"), "WRONGTYPE")
        assert cmd("RVGET", "base") == [epoch, rev, b"original"]
        assert client.pexpiretime("base") == deadline and client.dbsize() == 1
        assert cmd("RVREV") == [epoch, rev]
        assert cmd("RVCHANGES", epoch, rev - 1, 1)
        watcher.execute_command("MULTI")
        watcher.execute_command("GET", "base")
        assert watcher.execute_command("EXEC") == [b"original"]
        cmd("SELECT", 1)
        assert client.dbsize() == 0
        cmd("SELECT", 0)
        cmd("MULTI", "ROLLBACK")
        cmd("SET", "base", "updated")
        cmd("INCR", "counter")
        assert cmd("EXEC") == [b"OK", 1]
        assert cmd("RVVALIDATE", epoch, "base", rev) == [0]
        assert cmd("SET", "never", 1, "IFREV", 0)
        assert not cmd("SET", "never", 2, "IFREV", 0)
        token = cmd("RVLEASE", "lease", 45)
        assert cmd("RVLEASE", "lease", 10000) is None
        time.sleep(0.055)
        new = cmd("RVLEASE", "lease", 10000)
        assert new[0] == token[0] and new[1] > token[1]
        fails(lambda: cmd("RVCAS", token[0], 1, "lease", token[1], "SET", "result", "old"), "STALE")
        assert cmd("RVCAS", new[0], 2, "lease", new[1], "result", 0, "SET", "result", "new")
        assert client.get("result") == b"new"
        fails(lambda: cmd("RVCAS", epoch, 1, "absent", 0, "CONFIG", "RESETSTAT"), "unavailable")
        assert client.set("count", 0)
        barrier = threading.Barrier(6)

        def increment(worker):
            rng = random.Random(seed + worker)
            history = []
            with connect() as conn:
                barrier.wait()
                for _ in range(12):
                    while True:
                        start = time.monotonic_ns()
                        e, before, value = conn.execute_command("RVGET", "count")
                        time.sleep(rng.random() / 2000)
                        try:
                            new_value = conn.execute_command("RVCAS", e, 1, "count", before, "INCR", "count")
                        except redis.ResponseError as exc:
                            assert "STALE" in str(exc)
                            continue
                        assert new_value == int(value) + 1
                        history.append((start, time.monotonic_ns(), new_value))
                        break
            return history

        with ThreadPoolExecutor(6) as pool:
            history = [op for log in pool.map(increment, range(6)) for op in log]
        assert sorted(v for _, _, v in history) == list(range(1, 73))
        assert all(v < w for _, end, v in history for start, _, w in history if end < start)
        assert client.get("count") == b"72"


def verify(server):
    rp, np = port(), port()
    while np == rp:
        np = port()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_JOURNAL=str(root / "data.rvlog"), RIVET_FSYNC="always", RIVET_RING_CAPACITY="4")
        with process(server, [], env, root / "first.log") as p:
            with redis.Redis(port=rp, protocol=2) as r:
                wait_for(r.ping, [p])
            transactions(rp, 41703)
        with process(server, [], env, root / "second.log") as p:
            with redis.Redis(port=rp, protocol=2) as r:
                wait_for(r.ping, [p])
                assert r.get("count") == b"72" and r.get("result") == b"new"
                assert not r.keys("temporary:*")
    print("Rollback, ring and WATCH isolation, crash replay, cache validation, fencing and concurrent CAS histories passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    verify(p.parse_args().server.resolve())
