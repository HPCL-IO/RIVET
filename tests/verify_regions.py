"""Partition three independently writable RIVET regions and check CRDT convergence."""

import argparse
import json
import os
import secrets
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import redis
from verify_network import port, process, wait_for
from verify_replication import relay


def verify(server, root):
    secret = secrets.token_hex(20)
    (root / "secret").write_text(secret)
    key = b"data:\xff\0"

    def node(stack, n):
        rp, np = port(), port()
        env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
        env.update(
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
            RIVET_PASSWORD=secret,
            RIVET_JOURNAL=str(root / f"node-{n}.rvj"),
            RIVET_FSYNC="always",
        )
        proc = stack.enter_context(process(server, [], env, root / f"node{n}.log"))
        c = stack.enter_context(
            redis.Redis(port=rp, password=secret, protocol=2, socket_timeout=3)
        )
        wait_for(c.ping, [proc])
        return c, np

    def mutate(client, op, *values):
        return client.execute_command("RVCRDT", key, op, *values)

    def observe(client, op):
        return client.execute_command("RVCRDTREAD", key, op)

    def link(stack, label, left, right):
        gate, enabled = stack.enter_context(relay(right))
        auth = {"host": "127.0.0.1", "password_file": "secret"}
        cfg = {
            "left": dict(auth, port=left),
            "right": dict(auth, port=gate),
            "databases": [0, 3],
            "interval_seconds": 0.035,
            "full_sync_seconds": 0.25,
        }
        config = root / f"{label}.json"
        config.write_text(json.dumps(cfg))
        stack.enter_context(
            process(
                sys.executable,
                [
                    Path(__file__).resolve().parents[1] / "ha" / "regions.py",
                    "--config",
                    config,
                ],
                os.environ,
                root / f"{label}.log",
            )
        )
        return enabled

    with ExitStack() as stack:
        a, ap = node(stack, 0)
        b, bp = node(stack, 1)
        c, cp = node(stack, 2)
        ab = link(stack, "ab", ap, bp)
        bc = link(stack, "bc", bp, cp)
        mutate(a, "ADD", "remove", "add-win")
        mutate(a, "INCR", 10)
        mutate(a, "PUT", "original")
        wait_for(lambda: all(observe(n, "GET") == b"original" for n in (b, c)))
        old = observe(c, "EXPORT")
        assert observe(c, "COUNT") == 10
        ab.clear()
        bc.clear()
        time.sleep(0.4)
        mutate(a, "REM", "remove", "add-win")
        mutate(a, "INCR", -8)
        mutate(a, "PUT", "a")
        mutate(b, "ADD", "add-win", b"b\xff")
        mutate(b, "INCR", 7)
        mutate(b, "PUT", "b")
        mutate(c, "ADD", "from-c")
        mutate(c, "INCR", -3)
        mutate(c, "CLEAR")
        assert [observe(n, "COUNT") for n in (a, b, c)] == [2, 17, 7]
        assert [observe(n, "GET") for n in (a, b, c)] == [b"a", b"b", None]
        ab.set()
        bc.set()
        winner = None

        def converged():
            merged = [observe(n, "EXPORT") for n in (a, b, c)]
            return len(set(merged)) == 1 and observe(c, "COUNT") == 6

        wait_for(converged, seconds=20)
        winner = observe(a, "GET")
        assert winner in (b"a", b"b", None)
        for n in (a, b, c):
            assert set(observe(n, "MEMBERS")) == {b"add-win", b"b\xff", b"from-c"}
            assert mutate(n, "MERGE", old) == 0
            assert observe(n, "GET") == winner
        state = observe(a, "EXPORT")
        before = a.execute_command("RVREV")
        assert mutate(a, "MERGE", state) == 0 and a.execute_command("RVREV") == before
        try:
            mutate(a, "MERGE", b"RVC1garbage")
        except redis.ResponseError:
            pass
        else:
            raise AssertionError("invalid state accepted")
        assert observe(a, "EXPORT") == state
        with a.client() as tx:
            tx.execute_command("MULTI", "ROLLBACK")
            tx.execute_command("RVCRDT", "reverted", "PUT", "temporary")
            tx.execute_command("LPUSH", key, "wrong-type")
            try:
                tx.execute_command("EXEC")
            except redis.ResponseError:
                pass
            else:
                raise AssertionError("invalid transaction committed")
        assert a.execute_command("RVCRDTREAD", "reverted", "EXPORT") is None
        assert all(
            name != b"reverted" for name, _ in a.execute_command("RVCRDTPAGE", 20)[1]
        )
        for numbered in range(5):
            a.execute_command("RVCRDT", f"page-{numbered}", "PUT", "v")
        cursor = None
        pages = []
        while True:
            params = () if cursor is None else (cursor,)
            cursor, entries = a.execute_command("RVCRDTPAGE", 2, *params)
            pages.extend(row[0] for row in entries)
            if cursor is None:
                break
        assert pages == sorted({key, *[f"page-{i}".encode() for i in range(5)]})
        a.select(3)
        a.execute_command("RVCRDT", "elsewhere", "INCR", 101)
        a.select(0)
        c.select(3)
        wait_for(lambda: c.execute_command("RVCRDTREAD", "elsewhere", "COUNT") == 101)
        c.select(0)
        assert not c.exists("elsewhere")
    with ExitStack() as fresh:
        recovered, _ = node(fresh, 1)
        assert observe(recovered, "EXPORT") == state
        mutate(recovered, "INCR", 4)
        assert observe(recovered, "COUNT") == 10
        assert mutate(recovered, "MERGE", state) == 0
    print(
        "Three writable regions converged after isolation, stale replay, transitive exchange and durable restart"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        verify(args.server.resolve(), Path(folder))
