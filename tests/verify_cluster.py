"""Check a three-shard server through redis-py cluster and ordinary TCP clients."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile

import redis
from redis.exceptions import AskError, MovedError
from redis.cluster import key_slot
from verify_network import port, wait_for
from verify_tracking import Wire
from verify_native_topology import Client as Typed, auth, batch, blob, frame, item


def coordinated(seq, *items, epoch=b"", db=0):
    body = struct.pack(">HH", len(epoch), len(items)) + epoch + b"".join(items)
    return frame(seq, db, 3, body)


def check_native(ports, clients, keys):
    a, b, c = [k + b":\x00typed" for k in keys]
    assert clients[0].set(a, b"2", px=120000)
    expires = clients[0].pexpiretime(a)
    epoch, start = clients[1].execute_command("RVCLUSTER", "CURSOR")
    with Typed(ports[5]) as conn:
        assert conn.request(coordinated(1)) == (epoch, [])
        assert conn.request(coordinated(2, db=1))[1] == (0xffffffff, 1)
        request = coordinated(
            3, item(4, a, struct.pack(">q", -5), start),
            item(2, b, blob(b"\x00\xfe"), 0),
            item(1, a, expected=start + 1),
            item(2, c, blob(b"1")),
            item(4, c, struct.pack(">q", 3)),
            item(1, b), epoch=epoch,
        )
        token, rows = conn.request(request)
        assert token == epoch and [r[0] for r in rows] == [start + 1] * 6, rows
        assert [r[2] for r in rows] == [-3, None, b"-3", None, 4, b"\x00\xfe"]
        assert clients[0].pexpiretime(a) == expires
        assert clients[0].execute_command("RVCLUSTER", "GET", b) == [epoch, start + 1, b"\x00\xfe"]
        assert conn.request(request)[1] == (0, 3)
        bad = coordinated(4, item(3, c), item(1, a, expected=start), epoch=epoch)
        assert conn.request(bad)[1] == (1, 3)
        assert conn.request(coordinated(5, item(3, a), epoch=b"wrong"))[1] == (0xffffffff, 3)
        assert clients[2].get(c) == b"4"
        clients[1].config_set("maxmemory", 1)
        try:
            full = coordinated(6, item(3, c), item(2, b, blob(b"x" * 4096)))
            assert conn.request(full)[1] == (0xffffffff, 8)
        finally:
            clients[1].config_set("maxmemory", 0)
        assert clients[1].get(b) == b"\x00\xfe" and clients[2].get(c) == b"4"
        assert clients[0].execute_command("RVCLUSTER", "CURSOR") == [epoch, start + 1]
        feed = clients[1].execute_command("RVCLUSTER", "CHANGES", epoch, start, 10)
        assert len(feed) == 1 and set(feed[0][1][::2]) == {a, b, c}

    def race(port):
        with Typed(port) as conn:
            return conn.request(coordinated(
                7, item(3, a, expected=start + 1), item(3, b), item(3, c), epoch=epoch
            ))[1]

    with ThreadPoolExecutor(3) as pool:
        answers = list(pool.map(race, ports[3:]))
    assert answers.count((0, 3)) == 2 and [(start + 2, 3, None)] * 3 in answers
    assert clients[0].execute_command("RVCLUSTER", "CURSOR") == [epoch, start + 2]
    for client, key in zip(clients, [a, b, c]):
        assert client.get(key) is None


def verify(exe):
    with tempfile.TemporaryDirectory() as temp, ExitStack() as cleanup:
        root = Path(temp)
        ports = set()
        while len(ports) < 6:
            ports.add(port())
        ports = list(ports)
        nodes = [
            {"redis": f"127.0.0.1:{ports[i]}", "native": f"127.0.0.1:{ports[i + 3]}"}
            for i in range(3)
        ]
        manifest = root / "cluster.json"
        manifest.write_text(
            json.dumps({"directory": "data", "nodes": nodes}), encoding="utf-8"
        )
        keyfile = root / "key"
        keyfile.write_bytes(os.urandom(32))
        env = dict(
            os.environ,
            RIVET_CLUSTER_CONFIG=str(manifest),
            RIVET_STORAGE_KEY_FILE=str(keyfile),
            RIVET_FSYNC="always",
        )

        def launch():
            log = cleanup.enter_context((root / "cluster.log").open("ab"))
            p = subprocess.Popen([exe], env=env, stdout=log, stderr=log)

            def stop():
                if p.poll() is None:
                    p.kill()
                    p.wait(10)

            cleanup.callback(stop)
            for n in ports[:3]:

                def ready():
                    with redis.Redis(port=n, protocol=2, socket_timeout=1) as c:
                        return c.ping()

                wait_for(ready, [p], 40)
            return p

        initial = launch()
        admin = Wire(ports[0])
        try:
            node = admin.call("CLUSTER", "MYID")
            assert admin.call("CLUSTER", "LINKS") == []
            assert admin.call("CLUSTER", "REPLICAS", node) == []
            assert admin.call("CLUSTER", "SLAVES", node) == []
            assert admin.call("CLUSTER", "COUNT-FAILURE-REPORTS", node) == 0
            assert admin.call("CLUSTER", "BUMPEPOCH").startswith(b"+BUMPED ")
            unchanged = admin.call("CLUSTER", "BUMPEPOCH")
            assert unchanged.startswith(b"+STILL ")
            assert admin.call("CLUSTER", "DELSLOTS", 1, 1).startswith(b"-ERR")
            assert admin.call("CLUSTER", "DELSLOTSRANGE", 0, 2) == b"+OK"
            assert b"cluster_slots_assigned:16381" in admin.call("CLUSTER", "INFO")
            assert admin.call("CLUSTER", "ADDSLOTS", 0, 3).startswith(b"-ERR")
            assert b"cluster_slots_assigned:16381" in admin.call("CLUSTER", "INFO")
            assert admin.call("CLUSTER", "SAVECONFIG") == b"+OK"
        finally:
            admin.close()
        initial.kill()
        initial.wait(10)
        proc = launch()
        admin = Wire(ports[0])
        try:
            assert b"cluster_state:fail" in admin.call("CLUSTER", "INFO")
            assert admin.call("CLUSTER", "BUMPEPOCH") == unchanged
            assert admin.call("GET", "absent").startswith(b"-CLUSTERDOWN")
            assert admin.call("MGET", "absent", "other").startswith(b"-CLUSTERDOWN")
            assert admin.call("CLUSTER", "SLOTS")[0][0] == 3
            assert admin.call("CLUSTER", "ADDSLOTS", 0, 1, 2) == b"+OK"
            assert admin.call("CLUSTER", "DELSLOTS", 0) == b"+OK"
            assert admin.call("CLUSTER", "ADDSLOTSRANGE", 0, 0) == b"+OK"
            assert admin.call("CLUSTER", "FLUSHSLOTS") == b"+OK"
            assert admin.call("CLUSTER", "ADDSLOTSRANGE", 0, 5461) == b"+OK"
            assert b"cluster_state:ok" in admin.call("CLUSTER", "INFO")
        finally:
            admin.close()
        clients = [
            cleanup.enter_context(redis.Redis(port=n, protocol=2, socket_timeout=15))
            for n in ports[:3]
        ]
        cluster = cleanup.enter_context(
            redis.RedisCluster(
                host="127.0.0.1", port=ports[0], protocol=2, socket_timeout=10
            )
        )
        assert len(cluster.get_primaries()) == 3
        keys = []
        for i in range(3):
            keys.append(
                next(
                    k
                    for n in range(10000)
                    if (k := f"{{s{n}}}:v".encode()) and key_slot(k) * 3 // 16384 == i
                )
            )
        for i, k in enumerate(keys):
            local = k + b":local"
            remote = keys[(i + 1) % len(keys)] + b":remote"
            with Typed(ports[i + 3]) as native:
                put = item(2, local, blob(b"one"))
                assert native.request(batch(1, 0, put, item(1, local)))[1][1][2] == b"one"
                assert cluster.get(local) == b"one"
                assert native.request(batch(2, 0, item(1, remote)))[1] == (0xffffffff, 9)
                assert native.request(batch(3, 1, put))[1] == (0xffffffff, 1)
                cross = batch(4, 0, item(3, local), item(2, remote, blob(b"two")))
                assert native.request(cross)[1] == (0xffffffff, 9)
                assert cluster.get(local) == b"one" and cluster.get(remote) is None
                assert native.request(batch(5, 0, item(3, local)))[1][0][1] == 3
        check_native(ports, clients, keys)
        for i, k in enumerate(keys):
            assert cluster.set(k, str(i))
            assert clients[i].execute_command("CLUSTER", "KEYSLOT", k) == key_slot(k)
        for i, k in enumerate(keys):
            assert cluster.get(k) == str(i).encode()
            try:
                clients[(i + 1) % 3].get(k)
            except MovedError as e:
                assert e.port == ports[i]
            else:
                raise AssertionError("wrong node accepted single-key GET")
        base, key0, val0 = clients[1].execute_command("RVCLUSTER", "GET", keys[0])
        other, key2, val2 = clients[1].execute_command("RVCLUSTER", "GET", keys[2])
        assert base == other and val0 == b"0" and val2 == b"2" and key0 < key2
        absent = keys[1] + b":absent"
        assert clients[0].execute_command("RVCLUSTER", "GET", absent) == [base, 0, None]
        guarded = (
            "RVCAS",
            base,
            3,
            keys[0],
            key0,
            keys[2],
            key2,
            absent,
            0,
            "MSET",
            keys[0],
            "0",
            keys[2],
            "2",
        )

        def race(client):
            try:
                return client.execute_command(*guarded) in (True, b"OK")
            except redis.ResponseError as error:
                assert "STALE" in str(error)
                return False

        with ThreadPoolExecutor(2) as pool:
            assert sum(pool.map(race, clients[:2])) == 1
        new0 = clients[0].execute_command("RVCLUSTER", "GET", keys[0])
        new2 = clients[0].execute_command("RVCLUSTER", "GET", keys[2])
        assert new0[1] == new2[1] > key2
        with Typed(ports[4]) as native:
            for count in (2, 64, 65):
                reads = [item(1, keys[2 * (i % 2)], expected=new0[1]) for i in range(count)]
                token, rows = native.request(coordinated(count, *reads, epoch=new0[0]))
                assert token == new0[0]
                assert rows == [(new0[1], 1, (new0, new2)[i % 2][2]) for i in range(count)]
                reads[-1] = item(1, keys[2], expected=key2)
                assert native.request(coordinated(count, *reads))[1] == (0, 1)
                stale = coordinated(count, *reads, epoch=new0[0])
                assert native.request(stale)[1] == (count - 1, 3)
        assert clients[0].execute_command("RVCLUSTER", "CURSOR") == new0[:2]
        for client in clients:
            client.execute_command(
                "ACL",
                "SETUSER",
                "keyreader",
                "on",
                "nopass",
                "+rvcluster|get",
                b"~" + keys[0],
            )
        with redis.Redis(
            port=ports[1], username="keyreader", password="x", protocol=2
        ) as limited:
            assert limited.execute_command("RVCLUSTER", "GET", keys[0]) == new0
            try:
                limited.execute_command("RVCLUSTER", "GET", keys[2])
            except redis.exceptions.NoPermissionError:
                pass
            else:
                raise AssertionError("ungranted cluster key visible")
        with Typed(ports[4]) as limited:
            assert limited.request(auth(1, b"x", b"keyreader")) == (b"", [])
            assert limited.request(coordinated(2, item(1, keys[2]))) == (b"", (0, 6))
        previous = clients[0].execute_command("RVCLUSTER", "CURSOR")

        def independently(i):
            with clients[i].pipeline(transaction=False) as pipe:
                for j in range(8):
                    pipe.set(keys[i] + f":independent:{j}".encode(), str(j))
                assert all(pipe.execute())

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(independently, range(3)))
        independent = clients[2].execute_command("RVCLUSTER", "CHANGES", *previous, 100)
        assert [rev for rev, _ in independent] == list(
            range(previous[1] + 1, previous[1] + 25)
        )
        assert len({item[1][0] for item in independent}) == 24
        epoch, revision = clients[0].execute_command("RVCLUSTER", "CURSOR")
        with clients[0].pipeline(transaction=False) as p:
            p.execute_command("MULTI", "ROLLBACK")
            p.set(keys[0], "7")
            p.set(keys[2], "9")
            p.execute_command("EXEC")
            assert p.execute()[-1] == [b"OK", b"OK"]
        rows = clients[1].execute_command("RVCLUSTER", "CHANGES", epoch, revision, 10)
        assert len(rows) == 1 and set(rows[0][1][::2]) == {keys[0], keys[2]}, rows
        with clients[0].pipeline(transaction=False) as p:
            p.execute_command("MULTI", "ROLLBACK")
            p.set(keys[0], "fail")
            p.incr(keys[0])
            p.get(keys[2])
            p.execute_command("EXEC")
            assert isinstance(p.execute(raise_on_error=False)[-1], redis.ResponseError)
        assert cluster.get(keys[0]) == b"7"
        script = "local a=redis.call('INCRBY',KEYS[1],-1); local b=redis.call('INCRBY',KEYS[2],1); return {a,b}"

        def transfer(_):
            with redis.Redis(port=ports[1], protocol=2, socket_timeout=15) as c:
                return c.eval(script, 2, keys[0], keys[2])

        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(transfer, range(16)))
        assert all(sum(result) == 16 for result in results)
        assert cluster.get(keys[0]) == b"-9" and cluster.get(keys[2]) == b"25"
        ids = [c.execute_command("CLUSTER", "MYID") for c in clients]
        slot = key_slot(keys[0])
        admin = Wire(ports[0])
        try:
            assert admin.call("CLUSTER", "DELSLOTS", slot).startswith(b"-ERR")
        finally:
            admin.close()
        assert clients[0].pexpire(keys[0], 120000)
        expiry = clients[0].pexpiretime(keys[0])
        source, target = clients[0], clients[2]
        source.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", ids[2])
        target.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", ids[0])
        with Typed(ports[4]) as native:
            moving = coordinated(1, item(3, keys[1]), item(1, keys[0]))
            assert native.request(moving)[1] == (0xffffffff, 9)
            assert native.request(coordinated(2, item(1, keys[1])))[1][0][2] == b"1"
        new = keys[0] + b":else"
        try:
            source.get(new)
        except AskError as e:
            assert e.port == ports[2]
        else:
            raise AssertionError("expected ASK for missing migrating key")
        wire = Wire(ports[2])
        cleanup.callback(wire.close)
        assert (
            wire.call("ASKING") == b"+OK"
            and wire.call("SET", new, "imported") == b"+OK"
        )
        assert wire.call("ASKING") == b"+OK"
        dump = wire.call("DUMP", new)
        assert wire.call("RESTORE-ASKING", new, 0, dump, "REPLACE") == b"+OK"
        assert wire.call("GET", new).startswith(b"-MOVED ")
        read_imported = source.execute_command("RVCLUSTER", "GET", new)
        assert read_imported[1] > 0 and read_imported[2] == b"imported"
        version_before_move = source.execute_command("RVCLUSTER", "GET", keys[0])
        pre_move = source.execute_command("RVCLUSTER", "CURSOR")
        before = source.execute_command("RVCLUSTER", "CHANGES", epoch, revision, 4096)
        assert [rev for rev, _ in before] == list(range(revision + 1, pre_move[1] + 1))
        assert all(set(row[1][::2]) == {keys[0], keys[2]} for row in before[:17])
        channel = keys[0] + b":news"
        subscriber = Wire(ports[0])
        cleanup.callback(subscriber.close)
        assert subscriber.call("SSUBSCRIBE", channel) == [b"ssubscribe", channel, 1]
        assert source.spublish(channel, "first") == 1
        assert subscriber.reply() == [b"smessage", channel, b"first"]
        try:
            target.spublish(channel, "wrong owner")
        except MovedError as move:
            assert move.port == ports[0]
        else:
            raise AssertionError("non-owner published a shard message")
        source.execute_command("RVCLUSTER", "MOVE", slot, ids[2])
        assert subscriber.stream.read(1) == b""
        moved_subscriber = Wire(ports[2])
        cleanup.callback(moved_subscriber.close)
        assert moved_subscriber.call("SSUBSCRIBE", channel) == [b"ssubscribe", channel, 1]
        assert target.spublish(channel, "second") == 1
        assert moved_subscriber.reply() == [b"smessage", channel, b"second"]
        assert source.execute_command("RVCLUSTER", "CURSOR") == pre_move
        assert (
            source.execute_command("RVCLUSTER", "GET", keys[0]) == version_before_move
        )
        assert cluster.get(keys[0]) == b"-9" and cluster.get(new) == b"imported"
        assert target.execute_command("RVCLUSTER", "GET", new) == read_imported
        assert target.pexpiretime(keys[0]) == expiry
        assert source.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
        assert target.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 10
        with Typed(ports[3]) as native:
            assert native.request(coordinated(1, item(1, keys[0])))[1][0][0] == version_before_move[1]
            saved = keys[1] + b":durable"
            commit = coordinated(2, item(2, saved, blob(b"saved")), item(2, keys[2], blob(b"25")))
            reply = native.request(commit)
            assert reply[1][0][0] == reply[1][1][0] == pre_move[1] + 1
            pre_move = source.execute_command("RVCLUSTER", "CURSOR")
            before = source.execute_command("RVCLUSTER", "CHANGES", epoch, revision, 4096)
        proc.kill()
        proc.wait(10)
        restarted = launch()
        with Typed(ports[4]) as native:
            recovered = coordinated(1, item(1, saved), item(1, keys[2]))
            assert native.request(recovered) == (epoch, [(pre_move[1], 1, b"saved"), (pre_move[1], 1, b"25")])
        assert target.get(keys[0]) == b"-9" and target.pexpiretime(keys[0]) == expiry
        assert target.get(new) == b"imported" and clients[1].get(keys[1]) == b"1"
        assert clients[1].execute_command("RVCLUSTER", "CURSOR") == pre_move
        assert (
            target.execute_command("RVCLUSTER", "CHANGES", epoch, revision, 4096)
            == before
        )
        assert target.execute_command("RVCLUSTER", "CHANGES", *pre_move, 5) == []
        assert (
            target.execute_command("RVCLUSTER", "GET", keys[0]) == version_before_move
        )
        assert source.execute_command(
            "RVCAS",
            epoch,
            1,
            keys[0],
            version_before_move[1],
            "SET",
            keys[0],
            "after restart",
        )
        assert source.execute_command("RVCLUSTER", "CHANGES", *pre_move, 5) == [
            [pre_move[1] + 1, [keys[0], b"after restart"]]
        ]
        assert not (root / "data" / "pending.rvc").exists()
        assert target.save()
        restarted.kill()
        restarted.wait(10)
        snapshot = root / "data" / ids[2].decode("ascii") / "state.rvt"
        portable = root / "shard.rdb"
        subprocess.run(
            [exe, "--export-rdb", snapshot, portable], env=env, check=True, timeout=30
        )
        data = portable.read_bytes()
        assert (
            b"after restart" in data and b"cdc1." not in data and b"cdc2." not in data
        )
    print(
        "Three primaries, RVT/2 routing, coordinated commits, revision guards, OOM rollback, hash tags, MOVED/ASK, atomic migration, cross-shard rollback, concurrent Lua, batched feed and crash restart passed."
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    verify(p.parse_args().server.resolve())
