"""Load a RIVET snapshot and consume committed changes with a stock Redis replica."""
import argparse
import os
from pathlib import Path
import socket
import tempfile

import redis

from verify_network import port, process, wait_for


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
                assert r.execute_command("WAIT", 1, 10) == 0
                print("Redis replica loaded RDB, binary updates, TTL, deletion, multi-key and database changes")


def open_port(number):
    with socket.create_connection(("127.0.0.1", number), timeout=1):
        return True


if __name__ == "__main__":
    main()
