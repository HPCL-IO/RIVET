"""Check every changed list position, including retained revisions after shifts and rollback."""

import argparse
import os
from pathlib import Path
import random
import tempfile
import time

import redis
from verify_network import port, process, wait_for


def verify(server, directory):
    primary, native = port(), port()
    while primary == native:
        native = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{primary}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_SNAPSHOT=str(directory / "state.rvt"), RIVET_RING_CAPACITY="256", RIVET_ENABLE_DEBUG="1")
    client = redis.Redis(port=primary, protocol=2)
    key = "positions"
    with process(server, [], env, directory / "server.log") as child:
        wait_for(client.ping, [child])
        cmd = client.execute_command
        client.config_set("list-max-listpack-size", 3)
        client.rpush("encoding", "a", "b", "c")
        assert client.object("ENCODING", "encoding") == b"listpack"
        client.lset("encoding", 1, b"x\x00")
        assert client.object("ENCODING", "encoding") == b"quicklist"
        client.config_set("zset-max-listpack-entries", 0)
        client.zadd("restored-rank", {b"a\x00": 1.5})
        cmd("DEBUG", "RELOAD")
        assert client.object("ENCODING", "encoding") == b"listpack"
        assert client.lrange("encoding", 0, -1) == [b"a", b"x\x00", b"c"]
        assert client.object("ENCODING", "restored-rank") == b"skiplist"
        assert client.zscore("restored-rank", b"a\x00") == 1.5
        client.config_set("zset-max-listpack-entries", 128)
        client.config_set("list-max-listpack-size", -2)
        before = client.info("persistence")["rdb_changes_since_last_save"]
        client.config_set("maxmemory", client.info("memory")["used_memory_dataset"])
        try:
            client.rpush("encoding", b"large" * 400, b"second")
        except redis.ResponseError as exc:
            assert "OOM" in str(exc) or isinstance(exc, redis.exceptions.OutOfMemoryError)
        else:
            raise AssertionError("memory admission accepted an oversized list")
        assert client.info("persistence")["rdb_changes_since_last_save"] == before
        assert client.llen("encoding") == 3
        client.config_set("maxmemory", 0)
        rng = random.Random(8024)
        values = []
        revisions = {}
        epoch, cursor, _, _ = cmd("RVELEMSNAPSHOT", key)
        for i in range(240):
            old = values.copy()
            value = bytes([rng.randrange(4), 0, 255])
            action = rng.randrange(8) if values else 0
            if action == 0:
                batch = [value] * rng.randrange(1, 5)
                client.lpush(key, *batch)
                values = batch + values
            elif action == 1:
                client.rpush(key, value)
                values.append(value)
            elif action == 2:
                assert client.rpop(key) == values.pop()
            elif action == 3:
                index = rng.randrange(len(values))
                client.lset(key, index, value)
                values[index] = value
            elif action == 4:
                stop = rng.randrange(len(values))
                client.ltrim(key, 0, stop)
                values = values[:stop + 1]
            elif action == 5:
                assert client.lpop(key) == values.pop(0)
            elif action == 6:
                client.lrem(key, 0, value)
                values = [item for item in values if item != value]
            else:
                client.set("noise", str(i))
            revision = cmd("RVREV")[1]
            changed = []
            for index in range(max(len(old), len(values))):
                if index < min(len(old), len(values)) and old[index] == values[index]:
                    continue
                name = str(index).encode()
                if index < len(values):
                    revisions[name] = revision
                    changed.append([name, values[index], -1])
                else:
                    revisions.pop(name)
                    changed.append([name, None, -2])
            kind = b"list" if values else b"none"
            expected = [[revision, kind, sorted(changed)]] if changed else []
            assert cmd("RVELEMCHANGES", key, epoch, cursor, 4096) == [revision, expected]
            snapshot = sorted([str(n).encode(), revisions[str(n).encode()], v, -1]
                              for n, v in enumerate(values))
            assert cmd("RVELEMSNAPSHOT", key) == [epoch, revision, kind, snapshot]
            assert cmd("RVELEMREV", key, "01") is None
            cursor = revision
        client.hset("destination", mapping={b"2": b"a", b"field": b"z"})
        client.rpush("sort-input", 3, 1, 2)
        start = cmd("RVREV")[1]
        assert cmd("SORT", "sort-input", "STORE", "destination") == 3
        revision = cmd("RVREV")[1]
        assert cmd("RVELEMSNAPSHOT", "destination")[3] == [
            [str(i).encode(), revision, str(i + 1).encode(), -1] for i in range(3)]
        assert cmd("RVELEMCHANGES", "destination", epoch, start, 10)[1][0][2][-1] == [b"field", None, -2]
        client.set("destination", b"scalar")
        client.rpush("sort-input", 4)
        assert cmd("SORT", "sort-input", "STORE", "destination") == 4
        assert len(cmd("RVELEMSNAPSHOT", "destination")[3]) == 4
        client.config_set("list-max-listpack-size", 2)
        client.config_set("list-compress-depth", 1)
        client.rpush("retained-quicklist", *range(12))
        assert b"ql_listpack_max:2 ql_compressed:1" in cmd("DEBUG", "OBJECT", "retained-quicklist")
        client.config_set("list-max-listpack-size", 5)
        client.config_set("list-compress-depth", 0)
        assert b"ql_listpack_max:2 ql_compressed:1" in cmd("DEBUG", "OBJECT", "retained-quicklist")
        client.rpush("new-quicklist", *range(12))
        assert b"ql_listpack_max:5 ql_compressed:0" in cmd("DEBUG", "OBJECT", "new-quicklist")
        client.config_set("list-max-listpack-size", -2)
        for same in (False, True):
            timings = []
            for trial in range(3):
                target = f"timed-{same}-{trial}"
                pipeline = client.pipeline(transaction=False)
                for i in range(1536):
                    pipeline.lpush(target, b"same" if same else f"x{i}".encode())
                started = time.perf_counter_ns()
                counts = pipeline.execute()
                timings.append(round((time.perf_counter_ns() - started) / 1e6, 1))
                assert counts == list(range(1, 1537))
                snapshot = cmd("RVELEMSNAPSHOT", target)[3]
                assert len(snapshot) == 1536
                assert [r[0] for r in snapshot] == sorted(str(i).encode() for i in range(1536))
                for name, rev, val, expiry in snapshot:
                    assert val == (b"same" if same else f"x{1535-int(name)}".encode())
                    assert expiry == -1 and rev > 0
                client.delete(target)
            print(f"1536 LPUSH commands ({'equal' if same else 'distinct'} values), ms: {timings}")
    print("240 modeled list changes and six 1536-position snapshots passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
