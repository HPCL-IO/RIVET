"""Exercise database exchanges across tracking, watches, search metadata and recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import time

import redis

from verify_network import port, process, wait_for


def check(server, root):
    rp = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{port()}", RIVET_JOURNAL=str(root / "state.rvlog"),
               RIVET_FSYNC="always", RIVET_SNAPSHOT=str(root / "state.rvdb"))

    def start():
        return process(server, [], env, root / "server.log")

    def client(db):
        return redis.Redis(port=rp, db=db, protocol=2, socket_timeout=5)

    env['RIVET_ENABLE_DEBUG'] = '1'
    with start() as child, client(0) as a, client(1) as b, client(1) as waiter:
        wait_for(a.ping, [child])
        a.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 0)
        b.set("gone", "stale", px=1)
        time.sleep(0.01)
        with a.pipeline() as txn:
            txn.watch("gone")
            b.execute_command("SWAPDB", 0, 1)
            txn.multi()
            txn.ping()
            assert txn.execute() == [True]
        a.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 1)
        a.execute_command("FT.CREATE", "inventory", "ON", "HASH", "PREFIX", 1, "item:", "SCHEMA", "name", "TEXT")
        a.hset("item:1", "name", "apple")
        a.rpush("ready", "payload")
        a.set("timed", "old-a", px=600000)
        deadline = a.pexpiretime("timed")
        b.set("timed", "old-b")
        before = b.execute_command("RVGET", "timed")
        with a.pipeline() as watch, ThreadPoolExecutor() as pool:
            watch.watch("timed")
            pending = pool.submit(waiter.blpop, "ready", 3)
            wait_for(lambda: a.info("clients")["blocked_clients"] == 1, [child])
            assert a.execute_command("SWAPDB", 0, 1)
            assert pending.result() == (b"ready", b"payload")
            watch.multi()
            watch.get("timed")
            try:
                watch.execute()
            except redis.WatchError:
                pass
            else:
                raise AssertionError("WATCH retained a swapped key")
        assert b.execute_command("RVGET", "timed")[1] > before[1]
        assert b.pexpiretime("timed") == deadline
        assert a.get("timed") == b"old-b" and a.ttl("timed") == -1
        assert b.execute_command("FT.SEARCH", "inventory", "apple", "NOCONTENT") == [1, b"item:1"]
        assert a.execute_command("FT._LIST") == []
        rev = b.execute_command("RVREV")
        assert a.execute_command("SWAPDB", 1, 1)
        assert b.execute_command("RVREV") == rev
        for args, error in [(("bad", 70), "first"), ((70, "bad"), "second"), ((0, 16), "out of range")]:
            try:
                a.execute_command("SWAPDB", *args)
            except redis.ResponseError as exc:
                assert error in str(exc)
            else:
                raise AssertionError(args)
        child.kill()
        child.wait(5)
    with start() as child, client(0) as a, client(1) as b:
        wait_for(a.ping, [child])
        assert a.get("timed") == b"old-b" and b.get("timed") == b"old-a"
        assert b.pexpiretime("timed") == deadline
        assert a.execute_command("FT._LIST") == []
        assert b.execute_command("FT.SEARCH", "inventory", "apple", "NOCONTENT") == [1, b"item:1"]
        assert a.save()
    (root / "state.rvlog").unlink()
    with start() as child, client(0) as a, client(1) as b:
        wait_for(a.ping, [child])
        assert a.get("timed") == b"old-b" and b.pexpiretime("timed") == deadline
        assert b.execute_command("FT.SEARCH", "inventory", "apple", "NOCONTENT") == [1, b"item:1"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(args.server.resolve(), Path(directory))
    print("SWAPDB checks passed")
