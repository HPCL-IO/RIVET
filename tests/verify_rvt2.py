"""Verify shared RESP and native data, revision guards, access policies and recovery."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import select
import socket
import struct
import tempfile

import redis

from verify_native_topology import Client, auth, batch, blob, exact, item
from verify_network import port, process, wait_for, wait_for_port
from verify_tracking import Wire


GLOBAL = 0xffffffff
KEY = b"common:\x00\xff\r\n"
VALUE = bytes(range(256)) * 7
PASSWORD = b"local-protocol-test"


def put(key, value, expected=None):
    return item(2, key, blob(value), expected)


def add(key, delta):
    return item(4, key, struct.pack(">q", delta))


def dot(key, values):
    return item(5, key, blob(struct.pack(f"<{len(values)}f", *values)))


def legacy(endpoint, opcode, *args):
    with socket.create_connection(("127.0.0.1", endpoint), timeout=5) as sock:
        sock.sendall(b"RVT\x01")

        def call(op, arguments):
            sock.sendall(struct.pack(">BH", op, len(arguments)) + b"".join(map(blob, arguments)))
            tag = exact(sock, 1)[0]
            if tag == 0:
                return None
            assert tag in (1, 4), tag
            size = struct.unpack(">I", exact(sock, 4))[0]
            assert size <= 16 << 20, size
            return exact(sock, size)

        assert call(45, (b"default", PASSWORD)) == b"OK"
        return call(opcode, args)


def session(endpoint, protocol, db=0):
    return redis.Redis(host="127.0.0.1", port=endpoint, protocol=protocol, db=db,
                       username="default", password=PASSWORD, socket_timeout=5)


def shared(r2, r3, r15, np, client):
    assert r2.set(KEY, VALUE)
    assert r3.get(KEY) == legacy(np, 2, KEY) == VALUE
    epoch, [(rev, tag, value)] = client.request(batch(1, 0, item(1, KEY)))
    assert epoch and rev > 0 and (tag, value) == (1, VALUE)
    assert r3.execute_command("RVGET", KEY) == [epoch, rev, VALUE]
    assert legacy(np, 3, KEY, b"written by RVT/1") == b"OK"
    new_epoch, [(new_rev, tag, value)] = client.request(batch(2, 0, item(1, KEY)))
    assert new_epoch == epoch and new_rev > rev and (tag, value) == (1, b"written by RVT/1")
    assert client.request(batch(3, 0, put(KEY, b"bad", rev), epoch=epoch))[1] == (0, 3)
    assert client.request(batch(4, 0, put(KEY, b"bad", new_rev)))[1] == (0, 1)
    with r2.pipeline() as transaction:
        transaction.watch(KEY)
        _, [(written, tag, _), echoed] = client.request(
            batch(5, 0, put(KEY, VALUE, new_rev), item(1, KEY), epoch=epoch))
        assert tag == 2 and written > new_rev and echoed == (written, 1, VALUE)
        transaction.multi()
        transaction.set(KEY, b"lost")
        try:
            transaction.execute()
        except redis.WatchError:
            pass
        else:
            raise AssertionError("WATCH missed an RVT/2 write")
    assert r3.get(KEY) == legacy(np, 2, KEY) == VALUE
    assert client.request(batch(6, 0, put(b"rollback", b"staged"),
                                item(3, KEY, expected=rev), epoch=epoch))[1] == (1, 3)
    assert not r2.exists(b"rollback")
    assert client.request(batch(7, 0, item(1, KEY)))[1] == [(written, 1, VALUE)]
    assert r15.set(KEY, b"database-15")
    other, [entry] = client.request(batch(8, 15, item(1, KEY)))
    assert other != epoch and entry[1:] == (1, b"database-15")
    assert client.request(batch(9, 15, put(KEY, b"bad"), epoch=epoch))[1] == (GLOBAL, 3)
    for db in (16, 17, 65535):
        assert client.request(batch(10, db, put(KEY, b"private"))) == (b"", (GLOBAL, 1))
    assert (r3.get(KEY), r15.get(KEY)) == (VALUE, b"database-15")
    return epoch


def invalidation(rp, client, epoch):
    with closing(Wire(rp)) as observer:
        assert observer.call("AUTH", "default", PASSWORD) == b"+OK"
        observer.call("HELLO", 3)
        assert observer.call("CLIENT", "TRACKING", "ON") == b"+OK"
        assert observer.call("GET", KEY) == VALUE
        assert client.request(batch(15, 0, put(KEY, b"uncommitted"),
                                    item(3, KEY, expected=0), epoch=epoch))[1] == (1, 3)
        observer.quiet()
        assert client.request(batch(16, 0, put(KEY, b"new"), put(KEY, VALUE)))[1][-1][1] == 2
        assert observer.reply() == [b"invalidate", [KEY]]
        assert observer.call("GET", KEY) == VALUE


def arithmetic(r2, client):
    assert r2.set(b"counter", b"7", px=180_000)
    deadline = r2.pexpiretime(b"counter")
    _, [increment, read] = client.request(batch(20, 0, add(b"counter", -9), item(1, b"counter")))
    assert increment[1:] == (4, -2) and read == (increment[0], 1, b"-2")
    assert r2.get(b"counter") == b"-2" and r2.pexpiretime(b"counter") == deadline
    assert client.request(batch(21, 0, put(b"counter", b"4")))[1][0][1] == 2
    assert r2.pttl(b"counter") == -1
    assert r2.set(b"expired", b"old", px=40)
    wait_for(lambda: client.request(batch(22, 0, item(1, b"expired")))[1] == [(0, 0, None)])
    assert r2.set(b"vec", struct.pack("<4f", 1, -2, 0.5, 4))
    _, [product] = client.request(batch(23, 0, dot(b"vec", (2, 1, 4, -1))))
    assert product[1:] == (5, -2.0)
    assert r2.lpush(b"list", b"member") == 1
    assert client.request(batch(24, 0, put(b"wrongtype-rollback", b"x"), item(1, b"list")))[1] == (1, 4)
    assert not r2.exists(b"wrongtype-rollback") and r2.lrange(b"list", 0, -1) == [b"member"]
    assert r2.set(b"max", str((1 << 63) - 1))
    assert client.request(batch(25, 0, item(3, b"counter"), add(b"max", 1)))[1] == (1, 5)
    assert r2.get(b"counter") == b"4" and r2.get(b"max") == str((1 << 63) - 1).encode()
    assert client.request(batch(26, 0, item(3, b"max"), item(1, b"max")))[1][1] == (0, 0, None)
    assert not r2.exists(b"max")


def access(admin, np, epoch):
    with Client(np) as guest:
        assert guest.request(batch(40, 0, item(1, KEY))) == (b"", (GLOBAL, 10))
    with Client(np) as guest:
        assert guest.request(auth(41, b"invalid")) == (b"", (GLOBAL, 10))
    admin.execute_command("ACL", "SETUSER", "reader", "reset", "on", ">fixture", "+get", "~common:*")
    with Client(np) as reader:
        assert reader.request(auth(42, b"fixture", b"reader"))[1] == []
        assert reader.request(batch(43, 0, item(1, KEY)))[1][0][2] == VALUE
        assert reader.request(batch(44, 0, put(KEY, b"denied"))) == (b"", (0, 6))
        assert reader.request(batch(45, 0, item(1, b"counter"))) == (b"", (0, 6))
        assert reader.request(batch(46, 15, item(1, KEY))) == (b"", (GLOBAL, 6))
        admin.execute_command("ACL", "SETUSER", "reader", "-get")
        assert reader.request(batch(47, 0, item(1, KEY))) == (b"", (0, 6))
    admin.execute_command("ACL", "SETUSER", "writer", "reset", "on", ">fixture", "+set", "%W~out:*")
    with Client(np) as writer:
        assert writer.request(auth(48, b"fixture", b"writer"))[1] == []
        assert writer.request(batch(49, 0, put(b"out:a", b"yes")))[1][0][1] == 2
        assert writer.request(batch(50, 0, put(b"out:a", b"bad"), put(KEY, b"bad"))) == (b"", (1, 6))
        assert writer.request(batch(51, 0, put(b"out:new", b"bad", 0), epoch=epoch)) == (b"", (0, 6))
    assert admin.mget(KEY, b"out:a", b"out:new") == [VALUE, b"yes", None]


def limits(admin, np, client):
    before = admin.info("memory")["used_memory_dataset"]
    admin.config_set("maxmemory-policy", "noeviction")
    admin.config_set("maxmemory", before)
    original = client.request(batch(60, 0, item(1, KEY)))
    assert client.request(batch(61, 0, item(3, KEY), put(b"oversize", b"x" * (len(VALUE) + 8192))))[1] == (GLOBAL, 8)
    assert client.request(batch(62, 0, item(1, KEY))) == original
    assert not admin.exists(b"oversize")
    admin.config_set("maxmemory", 0)
    with Client(np) as writer:
        assert writer.request(auth(63, PASSWORD))[1] == []
        assert admin.execute_command("CLIENT", "PAUSE", 15000, "WRITE")
        try:
            writer.socket.sendall(batch(64, 0, put(b"paused", b"resumed")))
            assert client.request(batch(65, 0, item(1, b"paused")))[1] == [(0, 0, None)]
            assert not select.select([writer.socket], [], [], 0.05)[0]
        finally:
            assert admin.execute_command("CLIENT", "UNPAUSE")
        assert writer.read(64)[1][0][1] == 2 and admin.get(b"paused") == b"resumed"


def verify(binary, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    acl = root / "users.acl"
    acl.write_bytes(b"user default on >" + PASSWORD + b" ~* &* +@all\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_FSYNC="always", RIVET_JOURNAL=str(root / "effects.rvlog"), RIVET_ACL_FILE=str(acl))
    with (process(binary, [], env, root / "mixed.log") as proc, session(rp, 2) as r2,
          session(rp, 3) as r3, session(rp, 3, 15) as r15):
        wait_for(r2.ping, [proc])
        assert r3.ping()
        with Client(np) as client:
            assert client.request(auth(0, PASSWORD))[1] == []
            epoch = shared(r2, r3, r15, np, client)
            invalidation(rp, client, epoch)
            arithmetic(r2, client)
            access(r2, np, epoch)
            limits(r2, np, client)
            initial = r2.info("persistence")["rivet_journal_revision"]
            _, affected = client.request(batch(70, 0, put(b"journal:a", b"one"), put(b"journal:b", b"two")))
            assert [entry[1] for entry in affected] == [2, 2]
            assert r2.info("persistence")["rivet_journal_revision"] == initial + 1
            proc.kill()
            proc.wait(5)
    with process(binary, [], dict(env, RIVET_RESP="off"), root / "restart.log") as recovered:
        wait_for_port(np, [recovered])
        with socket.socket() as sock:
            assert sock.connect_ex(("127.0.0.1", rp)) != 0
        with Client(np) as client:
            assert client.request(auth(71, PASSWORD)) == (b"", [])
            restarted_epoch, entries = client.request(batch(72, 0, *(item(1, key) for key in
                [KEY, b"journal:a", b"journal:b", b"rollback", b"oversize"])))
            assert [x[2] for x in entries] == [VALUE, b"one", b"two", None, None]
            assert restarted_epoch and restarted_epoch != epoch
            assert client.request(batch(76, 0, put(b"journal:a", b"stale", affected[0][0]),
                                        epoch=epoch))[1] == (GLOBAL, 3)
            assert client.request(batch(77, 0, put(b"journal:a", b"fresh", entries[1][0]),
                                        epoch=restarted_epoch))[1][0][1] == 2
            assert legacy(np, 2, b"journal:a") == b"fresh"
            assert client.request(batch(73, 15, item(1, KEY)))[1][0][2] == b"database-15"
            assert legacy(np, 3, KEY, b"after restart") == b"OK"
            assert client.request(batch(74, 0, item(1, KEY)))[1][0][2] == b"after restart"
            assert client.request(batch(75, 0, put(KEY, VALUE)))[1][0][1] == 2
            assert legacy(np, 2, KEY) == VALUE
    print("RESP2, RESP3, RVT/1 and RVT/2 shared data, guards, TTL, WATCH, tracking, arithmetic, "
          "ACLs, memory rollback, client pause, journal crash recovery and RESP-off passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        verify(args.server.resolve(), Path(directory))
