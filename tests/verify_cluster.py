"""Check a three-shard server through redis-py cluster and ordinary TCP clients."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import tempfile

import redis
from redis.exceptions import AskError, MovedError
from redis.cluster import key_slot
from verify_network import port, wait_for
from verify_tracking import Wire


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

        proc = launch()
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
        assert clients[0].pexpire(keys[0], 120000)
        expiry = clients[0].pexpiretime(keys[0])
        source, target = clients[0], clients[2]
        source.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", ids[2])
        target.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", ids[0])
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
        pre_move = source.execute_command("RVCLUSTER", "CURSOR")
        before = source.execute_command("RVCLUSTER", "CHANGES", epoch, revision, 4096)
        assert [rev for rev, _ in before] == list(range(revision + 1, pre_move[1] + 1))
        assert all(set(row[1][::2]) == {keys[0], keys[2]} for row in before[:17])
        source.execute_command("RVCLUSTER", "MOVE", slot, ids[2])
        assert source.execute_command("RVCLUSTER", "CURSOR") == pre_move
        assert cluster.get(keys[0]) == b"-9" and cluster.get(new) == b"imported"
        assert target.pexpiretime(keys[0]) == expiry
        assert source.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0
        assert target.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 2
        proc.kill()
        proc.wait(10)
        launch()
        assert target.get(keys[0]) == b"-9" and target.pexpiretime(keys[0]) == expiry
        assert target.get(new) == b"imported" and clients[1].get(keys[1]) == b"1"
        assert clients[1].execute_command("RVCLUSTER", "CURSOR") == pre_move
        assert (
            target.execute_command("RVCLUSTER", "CHANGES", epoch, revision, 4096)
            == before
        )
        assert target.execute_command("RVCLUSTER", "CHANGES", *pre_move, 5) == []
        target.set(keys[0], "after restart")
        assert source.execute_command("RVCLUSTER", "CHANGES", *pre_move, 5) == [
            [pre_move[1] + 1, [keys[0], b"after restart"]]
        ]
        assert not (root / "data" / "pending.rvc").exists()
    print(
        "Three primaries, hash tags, MOVED/ASK, atomic migration, cross-shard rollback, concurrent Lua, batched feed and crash restart passed."
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    verify(p.parse_args().server.resolve())
