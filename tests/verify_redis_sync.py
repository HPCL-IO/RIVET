"""Load a RIVET snapshot and consume committed changes with a stock Redis replica."""
import argparse
import os
from pathlib import Path
import socket
import tempfile

import redis

from verify_network import port, process, wait_for


def script_effects(primary, replica, children):
    key = b"lua:set\x00"
    primary.sadd(key, b"a", b"b", b"c")
    removed = primary.eval("return redis.call('SPOP', KEYS[1], 1)", 1, key)
    assert len(removed) == 1
    primary.set("lua:counter", "1.5", px=120000)
    assert primary.eval("return redis.call('INCRBYFLOAT', KEYS[1], 2.25)", 1, "lua:counter") == b"3.75"
    assert primary.eval("return redis.call('EXPIRE', KEYS[1], 100)", 1, "lua:counter") == 1
    primary.eval("redis.call('SET',KEYS[1],'new');redis.call('PEXPIRE',KEYS[1],120000)", 1, "lua:multi")
    with replica.pubsub() as sub:
        sub.subscribe("lua:channel")
        assert sub.get_message(timeout=3)["type"] == "subscribe"
        primary.eval("redis.set_repl(redis.REPL_NONE);redis.call('PUBLISH',KEYS[1],'private');"
                     "redis.set_repl(redis.REPL_ALL);redis.call('PUBLISH',KEYS[1],'public')", 1, "lua:channel")
        assert sub.get_message(timeout=3)["data"] == b"public"
    primary.set("lua:done", "1")
    wait_for(lambda: replica.get("lua:done") == b"1", children)
    assert replica.smembers(key) == primary.smembers(key)
    assert replica.get("lua:counter") == b"3.75"
    assert replica.pexpiretime("lua:counter") == primary.pexpiretime("lua:counter")
    assert replica.get("lua:multi") == b"new"
    assert replica.pexpiretime("lua:multi") == primary.pexpiretime("lua:multi")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    primary, native, replica = port(), port(), port()
    while len({primary, native, replica}) != 3:
        native, replica = port(), port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{primary}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        with process(args.server, [], env, folder / "primary.log") as source:
            wait_for(lambda: open_port(primary), [source])
            r = redis.Redis(host="127.0.0.1", port=primary, socket_timeout=3)
            try:
                r.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", "0")
            except redis.ResponseError as exc:
                assert "not allowed" in str(exc)
            else:
                raise AssertionError("DEBUG enabled by default")
            r.set("snapshot", b"\x00hello\xff")
            r.rpush("list", "a", "b")
            r.config_set("repl-ping-replica-period", 1)
            child_args = ["--bind", "127.0.0.1", "--port", str(replica), "--dir", tmp,
                          "--save", "", "--appendonly", "no", "--replicaof", "127.0.0.1", str(primary)]
            with process(args.redis_server, child_args, env, folder / "replica.log") as target:
                procs = [source, target]
                wait_for(lambda: open_port(replica), procs)
                other = redis.Redis(host="127.0.0.1", port=replica, socket_timeout=3)
                wait_for(lambda: other.get("snapshot") == b"\x00hello\xff", procs)
                assert other.lrange("list", 0, -1) == [b"a", b"b"]
                r.rpush("list", b"c\x00")
                r.hset("hash", "field", "entry")
                r.set("expires", "live", px=60000)
                r.delete("snapshot")
                r.mset({"multi:1": "first", "multi:2": "second"})
                a = redis.Redis(host="127.0.0.1", port=primary, db=5)
                b = redis.Redis(host="127.0.0.1", port=replica, db=5)
                a.set("marker", "ready")
                wait_for(lambda: b.get("marker") == b"ready", procs)
                assert other.mget("multi:1", "multi:2") == [b"first", b"second"]
                assert other.lrange("list", 0, -1) == [b"a", b"b", b"c\x00"]
                assert other.hget("hash", "field") == b"entry"
                assert other.get("snapshot") is None
                assert other.get("expires") == b"live" and 0 < other.pttl("expires") <= 60000
                assert other.get("marker") is None
                stream, group, owner = b"stream\0", b"group\xff", b"owner\0"
                ids = [a.xadd(stream, {b"f": v}) for v in (b"a", b"b", b"c")]
                a.xgroup_create(stream, group, "0")
                with a.pipeline() as pipe:
                    pipe.xreadgroup(group, owner, {stream: ">"}, count=2)
                    pipe.xreadgroup(group, owner, {stream: ">"})
                    assert len(pipe.execute()) == 2
                a.set("marker", "group")
                wait_for(lambda: b.get("marker") == b"group", procs)
                assert [item[0] for item in b.xrange(stream)] == ids
                pending = b.xpending_range(stream, group, "-", "+", 10)
                assert [(p["message_id"], p["consumer"], p["times_delivered"]) for p in pending] == [
                    (i, owner, 1) for i in ids
                ]
                info = b.xinfo_groups(stream)[0]
                assert info["last-delivered-id"] == ids[-1] and info["entries-read"] == 3
                channel = b"channel\x00"
                with b.pubsub() as sub:
                    sub.subscribe(channel)
                    assert sub.get_message(timeout=2)["type"] == "subscribe"
                    a.publish(channel, b"single\xff")
                    with a.pipeline() as pipe:
                        pipe.publish(channel, b"first")
                        pipe.set("published", b"yes")
                        pipe.publish(channel, b"second")
                        pipe.execute()
                    with a.pipeline() as pipe:
                        pipe.mset({"fallback:1": b"one", "fallback:2": b"two"})
                        pipe.publish(channel, b"fallback")
                        pipe.execute()
                    assert [sub.get_message(timeout=3)["data"] for _ in range(4)] == [
                        b"single\xff", b"first", b"second", b"fallback"
                    ]
                assert b.get("published") == b"yes" and b.get("fallback:2") == b"two"
                script_effects(a, b, procs)
                assert r.execute_command("WAIT", 1, 10) == 0
                print("Redis replica loaded RDB, binary updates, TTL, deletion, multi-key and database changes, stream group deliveries and published messages")


def open_port(number):
    with socket.create_connection(("127.0.0.1", number), timeout=1):
        return True


if __name__ == "__main__":
    main()
