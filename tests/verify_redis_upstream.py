"""Follow two authenticated stock Redis primaries through partial sync, full sync and promotion."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile
import time

import redis

from verify_network import port, process, wait_for
from verify_replication import relay


def verify(args, root):
    used = set()
    while len(used) < 6:
        used.add(port())
    listener, native, first, second, cascade_port, cascade_native = used
    password = os.urandom(16).hex()
    base = {k: v for k,v in os.environ.items() if not k.startswith("RIVET_")}
    env = dict(base, RIVET_REDIS_COMPAT="8.0", RIVET_REDIS_BIND=f"127.0.0.1:{listener}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{native}", RIVET_REPL_USER="follower",
               RIVET_REPL_PASSWORD=password, RIVET_JOURNAL=str(root / "local.journal"), RIVET_FSYNC="always")
    with ExitStack() as stack:
        nodes = []
        for number in (first, second):
            directory = root / str(number)
            directory.mkdir()
            cfg = ["--bind", "127.0.0.1", "--port", str(number), "--dir", str(directory),
                   "--save", "", "--appendonly", "yes", "--appendfsync", "always",
                   "--repl-diskless-sync-delay", "0", "--repl-backlog-size", "32768",
                   "--requirepass", password]
            child = stack.enter_context(process(args.redis_server, cfg, base, directory / "redis.log"))
            r = stack.enter_context(redis.Redis(port=number, password=password, protocol=2))
            wait_for(r.ping, [child])
            r.execute_command("ACL", "SETUSER", "follower", "on", ">" + password, "+ping", "+info",
                              "+replconf", "+psync", "+sync")
            nodes.append(r)
        source, alternate = nodes
        proxy, link = stack.enter_context(relay(first))
        follower = stack.enter_context(process(args.server, [], env, root / "follower.log"))
        client = stack.enter_context(redis.Redis(port=listener, protocol=2))
        scoped = stack.enter_context(redis.Redis(port=listener, db=6, protocol=2))
        writer = stack.enter_context(redis.Redis(port=first, db=6, password=password, protocol=2, single_connection_client=True))
        wait_for(client.ping, [follower])
        client.set("replaced", "previous")
        writer.set(b"initial\x00", b"snapshot\xff")
        expiry = int(time.time() * 1000) + 360000
        writer.hset("hash", "a", b"data\x00")
        assert writer.execute_command("HPEXPIREAT", "hash", expiry, "FIELDS", 1, "a") == [1]
        source.execute_command("ACL", "SETUSER", "follower", "off")
        client.execute_command("REPLICAOF", "127.0.0.1", proxy)
        time.sleep(0.7)
        assert client.info("replication")["master_link_status"] == "down" and client.get("replaced") == b"previous"
        source.execute_command("ACL", "SETUSER", "follower", "on")
        status = lambda: client.info("replication")
        wait_for(lambda: status()["master_link_status"] == "up", [follower], seconds=25)
        assert status()["master_replid"] == source.info("replication")["master_replid"]
        assert scoped.get(b"initial\x00") == b"snapshot\xff" and client.get("replaced") is None
        assert scoped.execute_command("HPEXPIRETIME", "hash", "FIELDS", 1, "a") == [expiry]
        cascade_env = dict(base, RIVET_REDIS_COMPAT="8.0", RIVET_REDIS_BIND=f"127.0.0.1:{cascade_port}",
                           RIVET_NATIVE_BIND=f"127.0.0.1:{cascade_native}", RIVET_REPLICAOF=f"127.0.0.1:{listener}")
        cascade_process = stack.enter_context(process(args.server, [], cascade_env, root / "cascade.log"))
        cascade = stack.enter_context(redis.Redis(port=cascade_port, db=6, protocol=2))
        wait_for(lambda: cascade.get(b"initial\x00") == b"snapshot\xff", [follower, cascade_process])
        with writer.pipeline() as tx:
            tx.set("binary", b"\x00\xff").rpush("list", "a", "b").zadd("zset", {"m": 2})
            tx.pexpireat("binary", expiry).execute_command("BITFIELD", "bits", "SET", "u8", 0, 5).execute()
        assert writer.wait(1, 4000) == 1
        assert writer.execute_command("WAITAOF", 1, 1, 4000) == [1, 1]
        assert scoped.get("binary") == b"\x00\xff" and scoped.pexpiretime("binary") == expiry
        wait_for(lambda: cascade.get("binary") == b"\x00\xff" and cascade.zscore("zset", "m") == 2, [cascade_process])
        assert scoped.get("bits") == b"\x05"
        assert scoped.lrange("list", 0, -1) == [b"a", b"b"] and scoped.zscore("zset", "m") == 2
        try:
            scoped.set("private", "wrong")
        except redis.ReadOnlyError:
            pass
        else:
            raise AssertionError("replica accepted a local write")
        def sever():
            link.clear()
            wait_for(lambda: status()["master_link_status"] == "down" and source.info("replication")["connected_slaves"] == 0)
        sever()
        writer.set("after-gap", "resumed")
        link.set()
        wait_for(lambda: scoped.get("after-gap") == b"resumed", [follower])
        assert status()["rivet_partial_syncs"] == 1 and status()["rivet_full_syncs"] == 1
        sever()
        for i in range(96):
            writer.set("rollover", bytes([i]) * 4096)
        link.set()
        wait_for(lambda: scoped.get("rollover") == bytes([95]) * 4096, [follower])
        assert status()["rivet_full_syncs"] == 2
        with writer.pipeline() as tx:
            tx.set("uncommitted", "must not leak").execute_command("SORT", "list", "BY", "weight:*", "ALPHA", "STORE", "sorted").execute()
        writer.set("after-rejected-transaction", "must not pass")
        assert writer.wait(1, 800) == 0
        assert scoped.mget("uncommitted", "after-rejected-transaction") == [None, None]
        alternate.set("other", "primary")
        alternate.set("oversized", b"z" * (2 << 20))
        client.config_set("maxmemory", 1 << 20)
        client.execute_command("SLAVEOF", "127.0.0.1", second)
        wait_for(lambda: alternate.info("stats")["sync_full"] >= 1, [follower])
        assert scoped.get("after-gap") == b"resumed" and client.get("other") is None
        alternate.delete("oversized")
        client.config_set("maxmemory", 0)
        wait_for(lambda: client.get("other") == b"primary", [follower])
        assert scoped.get("after-gap") is None and status()["rivet_full_syncs"] == 3
        wait_for(lambda: cascade.get("binary") is None, [cascade_process])
        client.execute_command("REPLICAOF", "NO", "ONE")
        assert status()["role"] == "master" and client.set("promoted", "yes")
        alternate.set("post-promotion", "remote")
        assert client.get("post-promotion") is None
    with process(args.server, [], env, root / "restart.log") as child, redis.Redis(port=listener, protocol=2) as client:
        wait_for(client.ping, [child])
        assert client.mget("promoted", "other", "replaced", "post-promotion") == [b"yes", b"primary", None, None]
        assert client.execute_command("SELECT", 6)
        assert client.get("binary") is None and client.get("uncommitted") is None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args, Path(tmp))
    print("Authenticated Redis upstream, byte-offset recovery, isolated transaction rejection, replacement, promotion and journal recovery passed")


if __name__ == "__main__":
    main()
