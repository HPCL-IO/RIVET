"""Check element revisions, atomic snapshots, pagination and history rollover."""
import argparse
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time

import redis
from verify_network import port, process, wait_for


def lagged(call):
    try:
        call()
    except redis.ResponseError as error:
        assert "LAGGED" in str(error)
    else:
        raise AssertionError("expired cursor was accepted")


def check(r, key):
    cmd = r.execute_command
    epoch, start, kind, rows = cmd("RVELEMSNAPSHOT", key)
    assert (kind, rows) == (b"none", [])
    cmd("HSET", key, b"\x00b", "B", "a", "A")
    initial = cmd("RVELEMREV", key, "a")
    cmd("HSET", key, "a", "A")
    assert cmd("RVELEMREV", key, "a") == initial
    future = int(time.time() * 1000) + 60_000
    cmd("HPEXPIREAT", key, future, "FIELDS", 1, "a")
    expiry = cmd("RVELEMREV", key, "a")
    assert expiry > initial
    cmd("HDEL", key, b"\x00b")
    deleted = cmd("RVREV")[1]
    assert cmd("RVELEMREV", key, b"\x00b") is None
    cursor, changes = cmd("RVELEMCHANGES", key, epoch, start, 1)
    assert (cursor, changes) == (initial, [[initial, b"hash", [[b"\x00b", b"B", -1], [b"a", b"A", -1]]]])
    cursor, changes = cmd("RVELEMCHANGES", key, epoch, cursor, 10)
    assert changes == [[expiry, b"hash", [[b"a", b"A", future]]], [deleted, b"hash", [[b"\x00b", None, -2]]]]
    assert cmd("RVELEMSNAPSHOT", key) == [epoch, cursor, b"hash", [[b"a", expiry, b"A", future]]]
    for _ in range(15):
        r.incr("noise")
    lagged(lambda: cmd("RVELEMCHANGES", key, epoch, start, 10))
    assert cmd("RVELEMREV", key, "a") == expiry
    cmd("SET", key, "scalar")
    changed = cmd("RVREV")[1]
    assert cmd("RVELEMCHANGES", key, epoch, changed-1, 1) == [changed, [[changed, b"string", [[b"a", None, -2]]]]]
    r.delete(key)
    r.sadd(key, "a", "b")
    rev = cmd("RVREV")[1]
    r.srem(key, "b")
    assert cmd("RVELEMREV", key, "a") == rev
    r.delete(key)
    r.rpush(key, "a", "b")
    rev = cmd("RVREV")[1]
    r.rpush(key, "c")
    assert cmd("RVELEMREV", key, "1") == rev
    r.lpush(key, "prefix")
    assert cmd("RVELEMSNAPSHOT", key)[3][2][2] == b"b"
    r.delete(key)
    r.zadd(key, {"a": 4, "b": 2})
    rev = cmd("RVREV")[1]
    r.zincrby(key, 3, "a")
    assert cmd("RVELEMREV", key, "a") > rev and cmd("RVELEMREV", key, "b") == rev
    r.delete(key)
    r.xadd(key, {"k": "v"}, id="1-0")
    rev = cmd("RVELEMREV", key, "1-0")
    r.xgroup_create(key, "g", id="0")
    r.xreadgroup("g", "c", {key: ">"})
    assert cmd("RVELEMREV", key, "1-0") == rev
    assert cmd("RVELEMSNAPSHOT", key)[3] == [[b"1-0", rev, [b"k", b"v"], -1]]
    snapshot = cmd("RVELEMSNAPSHOT", key)
    history = cmd("RVELEMCHANGES", key, epoch, rev-1, 10)
    with r.client() as tx:
        tx.execute_command("MULTI", "ROLLBACK")
        tx.execute_command("DEL", key)
        for i in range(20):
            tx.execute_command("HSET", key, i, i)
        tx.execute_command("INCR", key)
        try:
            tx.execute_command("EXEC")
        except redis.ResponseError as error:
            assert "WRONGTYPE" in str(error)
        else:
            raise AssertionError("expected rollback")
    assert cmd("RVELEMSNAPSHOT", key) == snapshot
    assert cmd("RVELEMCHANGES", key, epoch, rev-1, 10) == history
    return epoch, rev


def replay(r):
    cmd = r.execute_command
    key = "replay"
    rng = random.Random(1212)
    epoch, cursor, _, _ = cmd("RVELEMSNAPSHOT", key)
    mirror = {}
    for _ in range(70):
        name = bytes([rng.randrange(8)])
        action = rng.randrange(5)
        if action == 0:
            r.hdel(key, name)
        elif action == 1:
            cmd("HPEXPIREAT", key, 5_000_000_000_123, "FIELDS", 1, name)
        elif action == 2:
            r.incr("unrelated")
        else:
            r.hset(key, name, bytes([rng.randrange(6)]))
        cursor, batches = cmd("RVELEMCHANGES", key, epoch, cursor, 1)
        for rev, _, rows in batches:
            for field, value, at in rows:
                if value is None:
                    mirror.pop(field)
                else:
                    mirror[field] = (rev, value, at)
        _, revision, _, rows = cmd("RVELEMSNAPSHOT", key)
        assert cursor == revision
        assert mirror == {field: (rev, value, at) for field, rev, value, at in rows}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--cli", type=Path)
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while rp == np:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_RING_CAPACITY="10", RIVET_SNAPSHOT=str(Path(tmp) / "snapshot"))
        r = redis.Redis(port=rp, db=10, protocol=2)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(r.ping, [child])
            old_epoch, rev = check(r, "collection")
            replay(r)
            if args.cli:
                def native(*args_):
                    return subprocess.check_output([str(args.cli.resolve()), "--addr", f"127.0.0.1:{np}", *args_], env=env).strip()
                assert native("HSET", "native", "field", "value") == b"1"
                assert int(native("RVELEMREV", "native", "field")) > 0
                assert b"value" in native("RVELEMSNAPSHOT", "native")
            check(redis.Redis(port=rp, db=11, protocol=3), "collection")
            assert r.save()
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(r.ping, [child])
            lagged(lambda: r.execute_command("RVELEMCHANGES", "collection", old_epoch, rev, 10))
            rows = r.execute_command("RVELEMSNAPSHOT", "collection")[3]
            assert rows[0][0] == b"1-0" and rows[0][2] == [b"k", b"v"]
    print("Hash expiry, no-op writes, deletes, all collection types, pagination, ring rollover and restart passed.")


if __name__ == "__main__":
    main()
