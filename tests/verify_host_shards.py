"""Verify independently stored network shards, cursor continuity and interrupted slot transfer."""

import argparse
import base64
import json
import os
import secrets
import select
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path

import redis
from redis.cluster import key_slot
from verify_network import port, process, wait_for
from verify_replication import relay

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def after_fetch(upstream):
    armed = threading.Event()
    fired = threading.Event()
    actions = []

    class Forward(socketserver.BaseRequestHandler):
        def handle(self):
            try:
                with socket.create_connection(
                    ("127.0.0.1", upstream), timeout=4
                ) as inner:
                    previous = b""
                    watched = False
                    while True:
                        ready, _, _ = select.select([inner, self.request], [], [], 2)
                        for sock in ready:
                            data = sock.recv(65536)
                            if not data:
                                return
                            if sock is self.request:
                                watched |= (
                                    armed.is_set()
                                    and b"$5\r\nFETCH\r\n" in (previous + data).upper()
                                )
                                previous = data[-16:]
                                inner.sendall(data)
                            else:
                                self.request.sendall(data)
                                if watched and armed.is_set():
                                    armed.clear()
                                    for call in actions:
                                        call()
                                    fired.set()
            except OSError:
                return

    class Listener(socketserver.ThreadingTCPServer):
        daemon_threads = True

    with Listener(("127.0.0.1", 0), Forward) as server:
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            yield server.server_address[1], armed, fired, actions
        finally:
            server.shutdown()
            t.join()


def distributed(clients, keys, cluster, split, armed, fired, restart):
    a, b = keys[0], keys[2]
    start = clients[0].execute_command("RVCLUSTER", "CURSOR")
    left = clients[2].execute_command("RVCLUSTER", "GET", a)
    right = clients[1].execute_command("RVCLUSTER", "GET", b)
    guard = ["RVCAS", start[0], 2, a, left[1], b, right[1], "MSET", a, "50", b, "50"]

    def race(c):
        try:
            return c.execute_command(*guard) in (b"OK", True)
        except redis.ResponseError as e:
            assert "STALE" in str(e)
            return False

    with ThreadPoolExecutor(2) as pool:
        assert sum(pool.map(race, clients[:2])) == 1
    rows = clients[1].execute_command("RVCLUSTER", "CHANGES", *start, 20)
    assert len(rows) == 1 and dict(
        zip(rows[0][1][::2], rows[0][1][1::2], strict=True)
    ) == {a: b"50", b: b"50"}
    with clients[0].client() as c:
        c.execute_command("MULTI", "ROLLBACK")
        c.execute_command("SET", a, "999")
        c.execute_command("LPUSH", b, "bad")
        try:
            c.execute_command("EXEC")
        except redis.ResponseError as e:
            assert "WRONGTYPE" in str(e)
        else:
            raise AssertionError("failed cross-shard transaction committed")
    assert cluster.get(a) == b"50"
    cut = clients[0].execute_command("RVCLUSTER", "CURSOR")
    with clients[1].client() as c:
        c.execute_command("MULTI", "ROLLBACK")
        c.execute_command("DECRBY", a, 5)
        c.execute_command("INCRBY", b, 5)
        c.execute_command("INCRBY", a, 5)
        c.execute_command("DECRBY", b, 5)
        assert c.execute_command("EXEC") == [45, 55, 50, 50]
    assert len(clients[2].execute_command("RVCLUSTER", "CHANGES", *cut, 2)) == 1
    for code in (
        "redis.call('SET',KEYS[1],'999'); return redis.call('GET','undeclared')",
        "redis.set_repl(redis.REPL_NONE); return redis.call('SET',KEYS[1],'999')",
    ):
        try:
            clients[0].eval(code, 1, a)
        except redis.ResponseError as e:
            assert "declared" in str(e) or "propagation" in str(e)
        else:
            raise AssertionError("unsafe scoped script succeeded")
    assert cluster.get(a) == b"50"
    script = "local a=redis.call('INCRBY',KEYS[1],-1); local b=redis.call('INCRBY',KEYS[2],1); return {a,b}"
    before = clients[0].execute_command("RVCLUSTER", "CURSOR")
    with ThreadPoolExecutor(4) as pool:
        replies = list(
            pool.map(lambda i: clients[i % 3].eval(script, 2, a, b), range(12))
        )
    assert all(sum(row) == 100 for row in replies)
    updates = clients[0].execute_command("RVCLUSTER", "CHANGES", *before, 32)
    assert [r[0] for r in updates] == list(range(before[1] + 1, before[1] + 13))
    assert all(sum(map(int, row[1][1::2])) == 100 for row in updates)
    armed.set()
    before = clients[0].execute_command("RVCLUSTER", "CURSOR")
    assert clients[0].eval(script, 2, a, b) == [37, 63]
    assert fired.is_set() and not split.is_set()
    assert clients[1].get(a) == b"37"
    try:
        clients[2].get(b)
    except redis.exceptions.TryAgainError:
        pass
    else:
        raise AssertionError("isolated participant served obsolete data")
    restart()
    split.set()
    wait_for(lambda: clients[2].get(b) == b"63", seconds=15)
    last = clients[1].execute_command("RVCLUSTER", "CHANGES", *before, 32)
    assert len(last) == 1 and dict(
        zip(last[0][1][::2], last[0][1][1::2], strict=True)
    ) == {a: b"37", b: b"63"}
    assert (
        clients[1].execute_command("RVCLUSTER", "GET", a)[1]
        == clients[0].execute_command("RVCLUSTER", "GET", b)[1]
        == last[0][0]
    )


def verify(server, runtime, image, root, stack, encrypted):
    tag = "rivet-host-shards-" + secrets.token_hex(5)

    def cli(*args):
        return subprocess.check_output([runtime, *args], text=True).strip()

    cli("network", "create", tag)
    stack.callback(cli, "network", "rm", tag)
    used = set()

    def allocate():
        while (p := port()) in used:
            continue
        used.add(p)
        return p

    etcd = [allocate() for _ in range(3)]
    names = [tag + str(i) for i in range(3)]
    initial = ",".join(f"n{i}=http://{name}:2380" for i, name in enumerate(names))
    for i, name in enumerate(names):
        cli(
            "run",
            "-d",
            "--name",
            name,
            "--network",
            tag,
            "-p",
            f"127.0.0.1:{etcd[i]}:2379",
            image,
            "/usr/local/bin/etcd",
            "--name",
            f"n{i}",
            "--data-dir",
            "/tmp/data",
            "--listen-client-urls",
            "http://0.0.0.0:2379",
            "--advertise-client-urls",
            f"http://{name}:2379",
            "--listen-peer-urls",
            "http://0.0.0.0:2380",
            "--initial-advertise-peer-urls",
            f"http://{name}:2380",
            "--initial-cluster",
            initial,
            "--initial-cluster-token",
            tag,
            "--log-level",
            "error",
        )
        stack.callback(cli, "rm", "-f", name)

    def ready():
        with urllib.request.urlopen(
            f"http://127.0.0.1:{etcd[0]}/health", timeout=1
        ) as response:
            return json.load(response).get("health") == "true"

    wait_for(ready, seconds=40)
    public = [allocate() for _ in range(3)]
    bound = list(public)
    public[2], armed, fired, actions = stack.enter_context(after_fetch(bound[2]))
    native = [allocate() for _ in range(3)]
    config = root / "nodes.json"
    config.write_text(
        json.dumps(
            [
                {"name": str(i), "host": "127.0.0.1", "port": p}
                for i, p in enumerate(public)
            ]
        )
    )
    pw = root / "worker.key"
    pw.write_text(secrets.token_hex(16))
    ap = root / "admin.key"
    ap.write_text(secrets.token_hex(20))
    routes = [stack.enter_context(relay(p)) for p in etcd]
    actions.append(routes[2][1].clear)
    encryption = root / "storage.key"
    encryption.write_bytes(secrets.token_bytes(32))

    def worker(i):
        env = dict(
            os.environ,
            RIVET_NATIVE_BIND=f"127.0.0.1:{native[i]}",
            RIVET_REDIS_BIND=f"127.0.0.1:{allocate()}",
            RIVET_QUORUM_WORKER="1",
            RIVET_PASSWORD=pw.read_text(),
        )
        return stack.enter_context(process(server, [], env, root / f"worker-{i}.log"))

    def frontend(i, volume=None):
        args = [
            ROOT / "ha/shards.py",
            "--node",
            str(i),
            "--port",
            str(bound[i]),
            "--members",
            config,
            "--volume",
            volume or root / f"{i}.sqlite",
            "--worker-port",
            str(native[i]),
            "--worker-password-file",
            pw,
            "--admin-password-file",
            ap,
            "--etcd",
            f"http://127.0.0.1:{routes[i][0]}",
            "--group",
            tag,
            "--etcd-timeout",
            "0.7",
            "--move-timeout",
            "1",
        ]
        if encrypted:
            args.extend(("--storage-key-file", encryption))
        return stack.enter_context(
            process(sys.executable, args, os.environ, root / f"front-{i}.log")
        )

    workers = [worker(i) for i in range(3)]
    fronts = [frontend(i) for i in range(3)]
    clients = [
        stack.enter_context(redis.Redis(port=p, protocol=2, socket_timeout=8))
        for p in public
    ]
    for i, c in enumerate(clients):
        wait_for(
            lambda c=c: c.execute_command("CLUSTER", "MYID"),
            [fronts[i], workers[i]],
            seconds=30,
        )
    cluster = stack.enter_context(
        redis.RedisCluster(
            host="127.0.0.1", port=public[0], protocol=2, socket_timeout=8
        )
    )
    admin = stack.enter_context(
        redis.Redis(
            port=public[0],
            username="admin",
            password=ap.read_text(),
            protocol=2,
            socket_timeout=10,
        )
    )
    assert len(cluster.get_primaries()) == 3
    keys = [
        next(
            k
            for j in range(200)
            if key_slot(k := f"{{slot-{j}}}:value".encode()) * 3 // 16384 == i
        )
        for i in range(3)
    ]
    epoch, start = clients[1].execute_command("RVCLUSTER", "CURSOR")
    for i, k in enumerate(keys):
        assert cluster.set(k, bytes([0, i, 255]))
        assert cluster.get(k) == bytes([0, i, 255])
    key_cut = clients[2].execute_command("RVCLUSTER", "GET", keys[0])
    number = key_slot(keys[0])
    tagkey = keys[0] + b":hash"
    with clients[0].pipeline() as tx:
        assert tx.hset(tagkey, mapping={b"a": b"first"}).hset(
            tagkey, mapping={b"a": b"last"}
        ).execute() == [1, 0]
    assert cluster.hget(tagkey, "a") == b"last"
    rows = clients[2].execute_command("RVCLUSTER", "CHANGES", epoch, start, 10)
    assert [r[0] for r in rows] == list(range(start + 1, start + 5))
    assert rows[-1][1] == [tagkey, [b"a", b"last"]]
    assert [
        c.execute_command("CLUSTER", "COUNTKEYSINSLOT", number) for c in clients
    ] == [2, 0, 0]
    other = clients[1].execute_command("CLUSTER", "MYID")
    try:
        clients[0].execute_command("RVCLUSTER", "MOVE", number, other)
    except redis.exceptions.NoPermissionError:
        pass
    else:
        raise AssertionError("ordinary data principal moved a slot")
    fronts[1].kill()
    fronts[1].wait(5)
    older = root / "previous.sqlite"
    with (
        sqlite3.connect(root / "1.sqlite") as original,
        sqlite3.connect(older) as backup,
    ):
        original.backup(backup)
    original.close()
    backup.close()
    fronts[1] = frontend(1)
    wait_for(lambda: clients[1].get(keys[1]) == bytes([0, 1, 255]), [fronts[1]])
    routes[1][1].clear()
    try:
        clients[1].set(keys[1], "unconfirmed")
    except redis.ResponseError as error:
        assert "quorum" in str(error)
    else:
        raise AssertionError("an isolated owner acknowledged a write")
    try:
        admin.execute_command("RVCLUSTER", "MOVE", number, other)
    except redis.ResponseError as error:
        assert "pending" in str(error)
    else:
        raise AssertionError("disconnected receiver confirmed the slot transfer")
    try:
        clients[0].set(keys[0], "unconfirmed")
    except redis.ResponseError as error:
        assert "transfer" in str(error)
    else:
        raise AssertionError("a moving slot accepted a write")
    assert cluster.set(keys[2], "outside the move")
    before_move = clients[0].execute_command("RVCLUSTER", "CURSOR")
    fronts[0].kill()
    fronts[0].wait(5)
    workers[0].kill()
    workers[0].wait(5)
    routes[1][1].set()

    def receiving():
        try:
            return clients[1].get(keys[0]) == bytes([0, 0, 255])
        except (redis.exceptions.MovedError, redis.exceptions.TryAgainError):
            return False

    wait_for(receiving, seconds=25)
    assert clients[1].hget(tagkey, "a") == b"last"
    assert clients[1].execute_command("RVCLUSTER", "GET", keys[0]) == key_cut
    assert clients[1].execute_command("RVCLUSTER", "CURSOR") == before_move
    workers[0], fronts[0] = worker(0), frontend(0)
    wait_for(
        lambda: clients[0].execute_command("CLUSTER", "COUNTKEYSINSLOT", number) == 0,
        [fronts[0]],
        seconds=20,
    )
    assert [
        c.execute_command("CLUSTER", "COUNTKEYSINSLOT", number) for c in clients
    ] == [0, 2, 0]
    assert cluster.set(keys[0], b"on-second") and cluster.get(keys[0]) == b"on-second"
    last = clients[2].execute_command("RVCLUSTER", "CHANGES", *before_move, 20)
    assert last == [[before_move[1] + 1, [keys[0], b"on-second"]]]
    assert cluster.get(keys[1]) == bytes([0, 1, 255])
    for proc in [*fronts, *workers]:
        proc.kill()
        proc.wait(5)
    workers = [worker(i) for i in range(3)]
    fronts = [frontend(i) for i in range(3)]
    wait_for(lambda: clients[1].get(keys[0]) == b"on-second", [fronts[1]], seconds=25)
    assert clients[1].execute_command("RVCLUSTER", "CHANGES", *before_move, 20) == last
    assert [
        c.execute_command("CLUSTER", "COUNTKEYSINSLOT", number) for c in clients
    ] == [0, 2, 0]
    assert len(cluster.get_primaries()) == 3
    extra = {(keys[2] + str(i).encode()): f"item-{i}".encode() for i in range(72)}
    pairs = list(extra.items())
    assert clients[2].mset(dict(pairs[:50]))
    assert clients[2].mset(dict(pairs[50:]))
    epoch, rev, stamp, now = clients[0].execute_command("RVCLUSTER", "SNAPSHOTCUT")
    try:
        clients[2].execute_command("RVCLUSTER", "FETCH", stamp, now, keys[2])
    except redis.exceptions.NoPermissionError:
        pass
    else:
        raise AssertionError("ordinary data principal fetched a raw participant image")
    snap = clients[1].execute_command("RVCLUSTER", "SNAPSHOT")
    values = dict(zip(snap[2][::2], snap[2][1::2], strict=True))
    assert (
        snap[:2] == [epoch, rev]
        and all(values[k] == v for k, v in pairs)
        and values[keys[0]] == b"on-second"
    )
    cursor = b"0"
    pages = []
    while cursor is not None:
        cursor, batch = clients[2].execute_command(
            "RVCLUSTER", "SNAPSHOTPART", stamp, now, cursor
        )
        pages.append(batch)
    assert len(pages) > 1 and {k for batch in pages for k, _ in batch} == {
        *extra,
        keys[2],
    }
    expiring = keys[2] + b":expires"
    assert cluster.set(expiring, "soon", px=400)
    try:
        clients[1].execute_command("RVCLUSTER", "SNAPSHOTPART", stamp, now, "0")
    except redis.exceptions.TryAgainError:
        pass
    else:
        raise AssertionError("a changed cut returned a partial snapshot")
    wait_for(
        lambda: (
            len(clients[0].execute_command("RVCLUSTER", "CHANGES", epoch, rev, 10)) == 2
        ),
        seconds=12,
    )
    assert clients[1].execute_command("RVCLUSTER", "CHANGES", epoch, rev, 10) == [
        [rev + 1, [expiring, b"soon"]],
        [rev + 2, [expiring, None]],
    ]

    def restart_target():
        for proc in (fronts[2], workers[2]):
            proc.kill()
            proc.wait(5)
        workers[2], fronts[2] = worker(2), frontend(2)

    distributed(clients, keys, cluster, routes[2][1], armed, fired, restart_target)
    if encrypted:
        prefix = f"/rivet/shards/{tag}/".encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{etcd[0]}/v3/kv/range",
            json.dumps(
                {
                    "key": base64.b64encode(prefix).decode(),
                    "range_end": base64.b64encode(prefix[:-1] + b"0").decode(),
                }
            ).encode(),
            {"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=4) as response:
            backing = [base64.b64decode(r["value"]) for r in json.load(response)["kvs"]]
        assert not any(
            b"outside the move" in v or base64.b64encode(b"on-second") in v
            for v in backing
        )
        assert not any(
            b"outside the move" in p.read_bytes() or keys[0] in p.read_bytes()
            for p in root.glob("*.sqlite*")
        )
    fronts[1].kill()
    fronts[1].wait(5)
    stale = frontend(1, older)

    def refused():
        try:
            clients[1].get(keys[0])
        except redis.exceptions.TryAgainError as error:
            return "behind" in str(error)
        return False

    wait_for(refused, [stale], seconds=15)
    print(
        "Three shards and three consensus members passed stock client routing, slot migration, global snapshots, expiry, cross-shard CAS, rollback, concurrent Lua transfers and participant crash recovery."
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--runtime", default="podman")
    p.add_argument("--etcd-image", default="quay.io/coreos/etcd:v3.6.5")
    p.add_argument("--encrypted", action="store_true")
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        verify(
            args.server.resolve(),
            args.runtime,
            args.etcd_image,
            Path(folder),
            stack,
            args.encrypted,
        )
