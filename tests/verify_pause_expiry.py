"""Verify paused key and field expiry, native visibility and revision publication."""

import argparse
import os
from pathlib import Path
import tempfile

import redis

from verify_native_topology import Client, auth, batch, item
from verify_network import port, process, wait_for


def verify(server, directory):
    primary, native = port(), port()
    while native == primary:
        native = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{primary}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_PASSWORD="paused-test")
    key, fields = b"\xffkey\x00", b"\xfehash\x00"
    with process(server, [], env, directory / "pause.log") as child:
        with redis.Redis(port=primary, password="paused-test", protocol=2, socket_timeout=5) as r:
            wait_for(r.ping, [child])
            with Client(native) as typed:
                assert typed.request(auth(1, b"paused-test"))[1] == []
                epoch, _ = typed.request(batch(2, 0))
                r.execute_command("FT.CREATE", "index", "ON", "HASH", "SCHEMA", "short", "TAG", "long", "TAG")
                with r.pipeline() as pipe:
                    pipe.set(key, b"\x00\xff", px=100)
                    pipe.hset(fields, mapping={b"short": b"x", b"long": b"y"})
                    pipe.execute_command("HPEXPIRE", fields, 100, "FIELDS", 1, "short")
                    pipe.execute_command("CLIENT", "PAUSE", 5000, "WRITE")
                    assert pipe.execute()[2] == [1]
                cursor = r.execute_command("RVREV")
                before = r.info("stats")["expired_keys"]
                wait_for(lambda: r.get(key) is None, [child])
                assert r.pttl(key) == -2 and not r.exists(key) and r.type(key) == b"none"
                assert r.execute_command("MEMORY", "USAGE", key) is None
                assert r.keys(b"*") == [fields] and r.randomkey() == fields
                assert r.hgetall(fields) == {b"long": b"y"}
                assert r.execute_command("FT.SEARCH", "index", "@short:{x}", "NOCONTENT") == [0]
                assert r.execute_command("FT.SEARCH", "index", "@long:{y}", "NOCONTENT") == [1, fields]
                assert r.execute_command("HPTTL", fields, "FIELDS", 1, "short") == [-2]
                assert typed.request(batch(3, 0, item(1, key, expected=0), epoch=epoch))[1] == [(0, 0, None)]
                assert r.execute_command("RVGET", key)[1:] == [0, None]
                assert r.execute_command("RVREV") == cursor
                assert r.info("stats")["expired_keys"] == before
                assert r.execute_command("CLIENT", "UNPAUSE")
                assert r.get(key) is None and r.hgetall(fields) == {b"long": b"y"}
                assert r.info("stats")["expired_keys"] == before + 1
                changes = r.execute_command("RVCHANGES", *cursor, 8)
                assert {row[1] for row in changes} == {key, fields}
                assert len(changes) == 2
    print("Paused key and hash-field expiration, RVT/2 visibility, revisions and resume passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
