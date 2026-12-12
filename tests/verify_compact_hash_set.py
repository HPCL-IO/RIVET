"""Compare compact hashes, sets and expiration records with an isolated Redis server."""

import argparse
import os
from pathlib import Path
import shutil
import tempfile
import time

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def verify(server, reference, directory):
    used = set()

    def endpoint():
        value = port()
        while value in used:
            value = port()
        used.add(value)
        return value

    primary, native, redis_port = endpoint(), endpoint(), endpoint()
    local = redis.Redis(port=primary, protocol=2)
    oracle = redis.Redis(port=redis_port, protocol=2)
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{primary}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_CONFIG=str(directory / "settings.conf"),
               RIVET_SNAPSHOT=str(directory / "data.rvt"))
    args = ["--bind", "127.0.0.1", "--port", str(redis_port), "--save", "",
            "--appendonly", "no", "--dir", str(directory)]
    comparisons = 0

    def same(*args):
        nonlocal comparisons
        with connection(local) as actual, connection(oracle) as expected:
            left, right = actual(*args), expected(*args)
        assert left == right, (args, left, right)
        comparisons += 1
        return left

    def encoding(key, name):
        assert same("OBJECT", "ENCODING", key) == name

    def contents(a, b, key):
        kind = a.type(key)
        if kind == b"hash":
            assert a.hgetall(key) == b.hgetall(key)
        else:
            assert kind == b"set" and a.smembers(key) == b.smembers(key)

    with process(reference, args, os.environ.copy(), directory / "redis.log") as ref:
        wait_for(oracle.ping, [ref])
        with process(server, [], env, directory / "server.log") as child:
            wait_for(local.ping, [child])
            for name in ("hash-max-listpack-entries", "hash-max-ziplist-entries",
                         "hash-max-listpack-value", "hash-max-ziplist-value",
                         "set-max-intset-entries", "set-max-listpack-entries",
                         "set-max-listpack-value"):
                same("CONFIG", "GET", name)
            same("CONFIG", "SET", "hash-max-ziplist-value", "1kb")
            same("CONFIG", "GET", "hash-max-listpack-value")
            same("CONFIG", "SET", "hash-max-ziplist-entries", 3, "hash-max-listpack-value", 4,
                 "set-max-intset-entries", 3, "set-max-listpack-entries", 6,
                 "set-max-listpack-value", 4)
            same("HSET", "hash", b"", b"\x00\xff", "1", "01", "-0", "0")
            encoding("hash", b"listpack")
            with connection(local) as call:
                assert call("MULTI", "ROLLBACK") == b"OK"
                assert call("HSET", "hash", "too-long", "large") == b"QUEUED"
                assert call("LPUSH", "hash", "wrong type") == b"QUEUED"
                assert call("EXEC")[0] == "error"
            contents(local, oracle, "hash")
            encoding("hash", b"listpack")
            at = int(time.time() * 1000) + 3600000
            same("HPEXPIREAT", "hash", at, "FIELDS", 2, "", "1")
            encoding("hash", b"listpackex")
            same("HPERSIST", "hash", "FIELDS", 2, "", "1")
            encoding("hash", b"listpackex")
            same("HPEXPIREAT", "hash", at, "FIELDS", 1, "-0")
            same("SADD", "numbers", -32768, 2147483647, -(2**63))
            encoding("numbers", b"intset")
            same("SADD", "mixed", 0, 1)
            same("SADD", "mixed", "01")
            same("SADD", "mixed", "-0", b"\x00\xff", b"")
            encoding("mixed", b"listpack")
            same("SADD", "expanded", b"first member")
            encoding("expanded", b"hashtable")
            same("HSET", "expanded-hash", "member", "v")
            encoding("expanded-hash", b"hashtable")
            same("SADD", "promote", 1)
            rev = local.execute_command("RVREV")
            same("SADD", "promote", 1, 1, 1, 1)
            encoding("promote", b"hashtable")
            assert local.execute_command("RVREV") == rev
            for key in ("hash", "numbers", "mixed", "expanded", "expanded-hash"):
                contents(local, oracle, key)
                for source, target in ((local, oracle), (oracle, local)):
                    clone = key + "-restored"
                    target.restore(clone, 0, source.dump(key), replace=True)
                    contents(target, source, key)
                    if target.type(clone) == b"hash":
                        assert target.hgetall(clone) == source.hgetall(key)
                    else:
                        assert target.smembers(clone) == source.smembers(key)
                    if key == "hash":
                        assert target.execute_command("HPEXPIRETIME", clone, "FIELDS", 1, "-0") == [at]
            same("SINTERSTORE", "intersection", "mixed", "numbers")
            same("HSET", "plain", "f", "v")
            same("SADD", "plain-set", "x")
            local.execute_command("CONFIG", "REWRITE")
            local.save()
        with process(server, [], env, directory / "restart.log") as child:
            wait_for(local.ping, [child])
            for key in ("hash", "numbers", "mixed", "expanded", "expanded-hash"):
                contents(local, oracle, key)
            encoding("hash", b"listpackex")
            same("HPEXPIRETIME", "hash", "FIELDS", 1, "-0")
            same("CONFIG", "GET", "hash-max-ziplist-entries")
            replica_port = endpoint()
            follower = redis.Redis(port=replica_port, protocol=2)
            follower_env = dict(env, RIVET_REDIS_BIND=f"127.0.0.1:{replica_port}",
                                RIVET_NATIVE_BIND=f"127.0.0.1:{endpoint()}",
                                RIVET_CONFIG=str(directory / "replica.conf"),
                                RIVET_SNAPSHOT=str(directory / "replica.rvt"))
            with process(server, [], follower_env, directory / "replica.log") as replica:
                wait_for(follower.ping, [replica])
                follower.config_set("hash-max-listpack-entries", 0)
                follower.config_set("set-max-listpack-entries", 0)
                follower.execute_command("REPLICAOF", "127.0.0.1", primary)
                wait_for(lambda: follower.sismember("plain-set", "x"), [child, replica])
                assert follower.object("ENCODING", "plain") == b"hashtable"
                assert follower.object("ENCODING", "plain-set") == b"hashtable"
                local.hset("plain", "new", b"\xff\x00")
                wait_for(lambda: follower.hget("plain", "new") == b"\xff\x00", [child, replica])
                assert follower.object("ENCODING", "plain") == b"hashtable"
    return comparisons


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--reference", type=Path, default=shutil.which("redis-server"))
    args = parser.parse_args()
    if not args.reference:
        parser.error("--reference must name a Redis 8 server executable")
    with tempfile.TemporaryDirectory() as tmp:
        checks = verify(args.server.resolve(), args.reference, Path(tmp))
    print(f"{checks} compact collection replies matched Redis. Bidirectional dumps, rollback, "
          "replication, historical integer widths and restart passed.")
