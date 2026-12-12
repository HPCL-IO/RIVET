"""Exercise journal recovery on a forcibly stopped server using Redis client sessions."""
import argparse
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import redis

from verify_network import port, process, wait_for


def check(server, policy, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{np}", RIVET_FSYNC=policy,
               RIVET_RING_CAPACITY="1", RIVET_JOURNAL=str(root / f"{policy}.rvlog"))
    def open_server():
        return process(server, [], env, root / f"{policy}.log")
    def client(db=0):
        return redis.Redis(port=rp, db=db, protocol=2, socket_timeout=4, single_connection_client=True)
    with open_server() as child, client() as c, client(1) as other, client() as reader:
        wait_for(c.ping, [child])
        c.set("keep", b"\x00\xff")
        initial = c.info("persistence")["rivet_journal_revision"]
        tx = c.pipeline()
        tx.set("keep", b"new").set("ttl", b"live", px=300_000).rpush("list", "a", "b").select(1).hset("h", "f", "v").select(0)
        tx.execute()
        committed = c.info("persistence")["rivet_journal_revision"]
        assert committed == initial + 1, (policy, initial, committed)
        deadline = c.pexpiretime("ttl")
        assert deadline > 0
        assert c.eval("redis.call('SET','n','1'); return redis.call('INCR','n')", 0) == 2
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(reader.blmove, "source", "dest", 3, "LEFT", "RIGHT")
            wait_for(lambda: c.info("clients")["blocked_clients"] == 1)
            c.rpush("source", b"moved")
            assert pending.result(3) == b"moved"
        if policy == "no":
            assert reader.execute_command("WAITAOF", 0, 0, 0) == [0, 0]
        if policy == "everysec":
            wait_for(lambda: c.execute_command("WAITAOF", 0, 0, 0) == [1, 0])
        assert c.execute_command("WAITAOF", 1, 0, 0) == [1, 0]
        assert reader.execute_command("WAITAOF", 0, 0, 0) == [1, 0]
        assert other.hget("h", "f") == b"v"
        started = time.monotonic()
        assert c.execute_command("WAITAOF", 1, 1, 40) == [1, 0]
        assert time.monotonic() - started >= 0.035
        with c.pipeline() as tx:
            tx.set("tx", 1).set("soon", 1, px=200).execute_command("WAITAOF", 1, 1, 0)
            assert tx.execute() == [True, True, [0, 0]]
        assert c.execute_command("WAITAOF", 1, 0, 0) == [1, 0]
        child.kill()
        child.wait(5)
    time.sleep(0.25)
    with open_server() as child, client() as c, client(1) as other:
        wait_for(c.ping, [child])
        assert c.mget("keep", "n", "soon", "source", "tx") == [b"new", b"2", None, None, b"1"]
        assert c.get("ttl") == b"live" and c.pexpiretime("ttl") == deadline
        assert c.lrange("list", 0, -1) == [b"a", b"b"]
        assert c.lrange("dest", 0, -1) == [b"moved"]
        assert other.hget("h", "f") == b"v"


def check_runtime(server, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    snapshot = root / "dynamic.rvt"
    log = root / "dynamic.rvt.appendonly.rvlog"
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_SNAPSHOT=str(snapshot), RIVET_ENABLE_DEBUG="1")

    def start():
        return process(server, [], env, root / "dynamic.log")

    def client():
        return redis.Redis(port=rp, protocol=2, socket_timeout=5)

    with start() as child, client() as db:
        wait_for(db.ping, [child])
        db.set("before", "old")
        assert db.save()
        wait_for(lambda: db.info("persistence")["rdb_bgsave_in_progress"] == 0, [child])
        db.set("before", b"live\x00\xff")
        assert db.config_set("appendfsync", "always")
        assert db.config_set("appendonly", "yes")
        assert log.is_file()
        assert db.rpush("after", "one", "two") == 2
        assert db.execute_command("DEBUG", "LOADAOF") == b"OK"
        assert db.get("before") == b"live\x00\xff"
        assert db.rpush("after", "three") == 3
        child.kill()
        child.wait(5)
    with start() as child, client() as db:
        wait_for(db.ping, [child])
        assert db.config_get("appendonly") == {"appendonly": "yes"}
        assert db.get("before") == b"live\x00\xff"
        assert db.lrange("after", 0, -1) == [b"one", b"two", b"three"]
        assert db.config_set("appendonly", "no")
        assert snapshot.is_file() and not log.exists()
        child.kill()
        child.wait(5)
    with start() as child, client() as db:
        wait_for(db.ping, [child])
        assert db.config_get("appendonly") == {"appendonly": "no"}
        assert db.get("before") == b"live\x00\xff"
        assert db.lrange("after", 0, -1) == [b"one", b"two", b"three"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check_runtime(args.server.resolve(), Path(tmp))
        print("Runtime logging, replay, forced restart and durable disable passed", flush=True)
        for policy in ["always", "everysec", "no"]:
            check(args.server.resolve(), policy, Path(tmp))
            print(f"{policy}: transaction, script, blocking move, fsync and crash recovery passed", flush=True)
