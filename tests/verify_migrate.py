"""Exercise server-to-server key migration, recovery and destination permissions."""

import argparse
import os
from pathlib import Path
import tempfile
import time

import redis

from verify_network import port, process, wait_for


def rejects(action, reason):
    try:
        action()
    except redis.ResponseError as error:
        assert reason.lower() in str(error).lower(), error
    else:
        raise AssertionError(f"expected {reason}")


def verify(server, directory):
    ports = []
    while len(ports) < 4:
        candidate = port()
        if candidate not in ports:
            ports.append(candidate)
    src_port, dst_port, src_native, dst_native = ports
    loopback = "127.0.0.1"
    base = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    src_env = dict(base, RIVET_REDIS_BIND=f"{loopback}:{src_port}",
                   RIVET_NATIVE_BIND=f"{loopback}:{src_native}",
                   RIVET_MIGRATE_TARGETS=f"{loopback}:{dst_port}",
                   RIVET_JOURNAL=str(directory / "source.journal"), RIVET_FSYNC="always")
    dst_env = dict(base, RIVET_REDIS_BIND=f"{loopback}:{dst_port}",
                   RIVET_NATIVE_BIND=f"{loopback}:{dst_native}")
    with process(server, [], src_env, directory / "source.log") as source, redis.Redis(port=src_port) as r:
        wait_for(r.ping, [source])
        with process(server, [], dst_env, directory / "target.log") as target, redis.Redis(port=dst_port) as d, redis.Redis(port=dst_port, db=3) as result:
            wait_for(d.ping, [target])

            def migrate(key, *options, client=r, timeout=2500):
                return client.execute_command("MIGRATE", loopback, dst_port, key, 3, timeout, *options)

            key = b"cart:\x00\xff"
            value = b"item\x00\r\n\xff"
            r.hset(key, mapping={value: value})
            until = int(time.time() * 1000) + 90000
            r.pexpireat(key, until)
            assert migrate(key, "COPY") == b"OK"
            assert r.hgetall(key) == result.hgetall(key) == {value: value}
            assert r.pexpiretime(key) == result.pexpiretime(key) == until
            assert not d.exists(key)
            assert r.info("stats")["migrate_cached_sockets"] == 1
            rejects(lambda: migrate(key), "already exists")
            assert r.exists(key)
            assert migrate(key, "REPLACE") == b"OK"
            assert not r.exists(key) and result.hget(key, value) == value
            assert migrate(key) == b"NOKEY"
            rejects(lambda: migrate("x", "KEYS", "y"), "empty string")
            rejects(lambda: migrate(key, timeout=30001), "timeout")
            assert r.execute_command("MIGRATE", loopback, src_port, key, 0, 100) == b"NOKEY"
            r.set("denied-destination", "retain")
            rejects(lambda: r.execute_command("MIGRATE", loopback, src_port, "denied-destination", 0, 100), "destination")
            assert r.get("denied-destination") == b"retain"

            r.mset({"first": "first-value", "already": "new-value"})
            result.set("already", "old-value")
            rejects(lambda: migrate("", "KEYS", "first", "already"), "already exists")
            assert r.mget("first", "already") == [b"first-value", b"new-value"]
            assert result.mget("first", "already") == [b"first-value", b"old-value"]
            assert migrate("", "REPLACE", "KEYS", "first", "missing", "already", "first") == b"OK"
            assert r.mget("first", "already") == [None, None]
            assert result.mget("first", "already") == [b"first-value", b"new-value"]

            r.set("allowed:copy", "safe")
            r.set("private", "untouched")
            r.execute_command("ACL", "SETUSER", "copier", "on", ">source-pass", "%R~allowed:*", "+migrate")
            with redis.Redis(port=src_port, username="copier", password="source-pass") as copier:
                assert migrate("allowed:copy", "COPY", client=copier) == b"OK"
                rejects(lambda: migrate("allowed:copy", "REPLACE", client=copier), "permission")
                rejects(lambda: migrate("", "COPY", "REPLACE", "KEYS", "allowed:copy", "private", client=copier), "permission")
            assert r.get("allowed:copy") == b"safe" and not result.exists("private")
            d.execute_command("ACL", "SETUSER", "writer", "on", ">target-pass", "~allowed:*", "+restore", "+select")
            rejects(lambda: migrate("private", "AUTH2", "writer", "wrong"), "invalid username")
            rejects(lambda: migrate("private", "AUTH2", "writer", "target-pass"), "permission")
            assert r.get("private") == b"untouched" and not result.exists("private")
            assert migrate("allowed:copy", "REPLACE", "AUTH2", "writer", "target-pass") == b"OK"
            assert not r.exists("allowed:copy")
            pipe = r.pipeline(transaction=True)
            pipe.execute_command("MIGRATE", loopback, dst_port, "private", 3, 100)
            rejects(pipe.execute, "transaction")
            assert r.get("private") == b"untouched" and not result.exists("private")

            d.execute_command("CLIENT", "PAUSE", 500, "ALL")
            rejects(lambda: migrate("private", timeout=30), "IOERR")
            assert r.get("private") == b"untouched"
            wait_for(d.ping, [target])
            assert migrate("private", "COPY") == b"OK"
            wait_for(lambda: r.info("stats")["migrate_cached_sockets"] == 0, seconds=13)
        r.set("offline", "retain")
        rejects(lambda: migrate("offline", timeout=200), "IOERR")
        assert r.get("offline") == b"retain"
    with process(server, [], src_env, directory / "restart.log") as child, redis.Redis(port=src_port) as r:
        wait_for(r.ping, [child])
        assert r.mget("first", "already", "allowed:copy", "private", "offline") == [None, None, None, b"untouched", b"retain"]
    print("Binary migration, TTL, database selection, ACLs, multiple keys, failures, socket expiry and journal recovery passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
