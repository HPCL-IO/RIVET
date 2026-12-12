"""Compare sorted-set storage transitions with a disposable Redis instance."""

import argparse
import os
import secrets
import tempfile
from pathlib import Path

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def exercise(binary, reference, directory):
    primary, native = port(), port()
    while primary == native:
        native = port()
    env = dict(
        os.environ,
        RIVET_REDIS_BIND=f"127.0.0.1:{primary}",
        RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
        RIVET_CONFIG=str(directory / "settings.conf"),
        RIVET_SNAPSHOT=str(directory / "state.rvt"),
    )
    local = redis.Redis(port=primary, protocol=2)
    key = b"rivet-encoding-" + secrets.token_hex(8).encode()
    other = key + b"-other"
    ref_config = reference.config_get("zset-max-listpack-*")
    count = 0

    def same(*cmd):
        nonlocal count
        left = local.execute_command(*cmd)
        right = reference.execute_command(*cmd)
        assert left == right, (cmd, left, right)
        count += 1

    def state(k, expected):
        same("OBJECT", "ENCODING", k)
        assert local.object("ENCODING", k) == expected
        same("ZRANGE", k, 0, -1, "WITHSCORES")

    try:
        with process(binary, [], env, directory / "before.log") as child:
            wait_for(local.ping, [child])
            for name in [
                "zset-max-listpack-entries",
                "zset-max-listpack-value",
                "zset-max-ziplist-entries",
                "zset-max-ziplist-value",
            ]:
                same("CONFIG", "GET", name)
            same(
                "CONFIG",
                "SET",
                "zset-max-ziplist-entries",
                3,
                "zset-max-listpack-value",
                4,
            )
            same("ZADD", key, 2, "m", 0, b"\xff", 1, "00")
            state(key, b"listpack")
            packed_size = local.memory_usage(key)
            same("ZADD", key, 2, "four")
            state(key, b"skiplist")
            same("ZREM", key, "four")
            state(key, b"skiplist")
            assert local.memory_usage(key) > packed_size
            same("ZRANGESTORE", other, key, 0, -1)
            state(other, b"listpack")
            same("CONFIG", "SET", "zset-max-listpack-entries", 0)
            same("ZREM", other, "m")
            state(other, b"listpack")
            before = local.execute_command("RVREV")
            same("ZADD", other, "XX", 1, "00")
            assert local.execute_command("RVREV") == before
            state(other, b"skiplist")
            same("CONFIG", "SET", "zset-max-listpack-entries", 3)
            same("DEL", other)
            same("ZADD", other, 0, "shorter")
            state(other, b"skiplist")
            same("DEL", other)
            same("ZADD", other, 1, "x", 2, "x", 3, "x", 4, "x")
            state(other, b"skiplist")
            same("DEL", other)
            same("ZADD", other, 0, "x")
            with connection(local) as command:
                assert command("MULTI", "ROLLBACK") == b"OK"
                assert command("ZADD", other, 2, "oversized") == b"QUEUED"
                assert command("LPUSH", other, "wrong type") == b"QUEUED"
                assert command("EXEC")[0] == "error"
            state(other, b"listpack")
            used = {primary, native}

            def unique():
                endpoint = port()
                while endpoint in used:
                    endpoint = port()
                used.add(endpoint)
                return endpoint

            fport = unique()
            follower_env = dict(
                env,
                RIVET_REDIS_BIND=f"127.0.0.1:{fport}",
                RIVET_NATIVE_BIND=f"127.0.0.1:{unique()}",
                RIVET_CONFIG=str(directory / "replica.conf"),
                RIVET_SNAPSHOT=str(directory / "replica.rvt"),
            )
            with process(
                binary, [], follower_env, directory / "replica.log"
            ) as replica:
                follower = redis.Redis(port=fport, protocol=2)
                wait_for(follower.ping, [replica])
                follower.config_set("zset-max-listpack-entries", 0)
                follower.execute_command("REPLICAOF", "127.0.0.1", primary)
                wait_for(lambda: follower.zscore(other, "x") == 0, [child, replica])
                assert follower.object("ENCODING", other) == b"skiplist"
                same("ZADD", other, 1, "new")
                wait_for(lambda: follower.zscore(other, "new") == 1, [child, replica])
                assert follower.object("ENCODING", other) == b"skiplist"
                state(other, b"listpack")
            local.execute_command("CONFIG", "REWRITE")
            local.save()
        with process(binary, [], env, directory / "after.log") as child:
            wait_for(local.ping, [child])
            same("CONFIG", "GET", "zset-max-listpack-entries")
            state(other, b"listpack")
            same("ZRANGE", key, 0, -1, "WITHSCORES")
        return count
    finally:
        reference.delete(key, other)
        for name, value in ref_config.items():
            reference.config_set(name, value)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--reference-port", type=int, required=True)
    args = parser.parse_args()
    reference = redis.Redis(port=args.reference_port, db=10, protocol=2)
    with tempfile.TemporaryDirectory() as tmp:
        count = exercise(args.server.resolve(), reference, Path(tmp))
    print(
        f"{count} storage transitions and replies matched. Memory, rollback and config rewrite/restart passed."
    )
