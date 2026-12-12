"""Round-trip Redis dump payloads and RDB files using isolated reference servers."""
import argparse
import os
import secrets
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import redis
from verify_network import port, process, wait_for


@contextmanager
def reference(runtime, image, rdb=None):
    name = "rivet-rdb-" + secrets.token_hex(6)
    def cli(*args):
        return subprocess.check_output([runtime, *map(str, args)], text=True).strip()
    cli("create", "--name", name, "-p", "127.0.0.1::6379", "-v", "/data", image,
        "redis-server", "--save", "", "--appendonly", "no", "--protected-mode", "no")
    try:
        if rdb:
            cli("cp", rdb, f"{name}:/data/dump.rdb")
        cli("start", name)
        host_port = int(cli("port", name, "6379/tcp").split(":")[-1])
        with redis.Redis(port=host_port, protocol=2) as client:
            wait_for(client.ping)
            yield client, lambda path: cli("cp", f"{name}:/data/dump.rdb", path)
    except Exception:
        print(cli("logs", "--tail", "25", name))
        raise
    finally:
        cli("rm", "-fv", name)


def read(c, key):
    kind = c.type(key)
    if kind == b"string":
        return c.get(key)
    if kind == b"list":
        return c.lrange(key, 0, -1)
    if kind == b"hash":
        return c.hgetall(key)
    if kind == b"set":
        return c.smembers(key)
    if kind == b"zset":
        return c.zrange(key, 0, -1, withscores=True)
    raise AssertionError(f"unexpected type {kind!r}")


def verify(runtime, image, server, root):
    source = root / "source.rdb"
    snapshot = root / "converted.rvt"
    output = root / "exported.rdb"
    rp, np = port(), port()
    while np == rp:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_SNAPSHOT=str(snapshot))
    encode = lambda *args: subprocess.run([server, *args], check=True, capture_output=True)
    with reference(runtime, image) as (r, download):
        version = tuple(int(n) for n in r.info("server")["redis_version"].split(".")[:2])
        r.config_set("hash-max-ziplist-entries", 3)
        if version >= (7, 2):
            r.config_set("set-max-listpack-entries", 3)
        r.config_set("zset-max-ziplist-entries", 3)
        r.config_set("list-max-ziplist-size", 2)
        r.set(b"binary\xff", b"\x00\xff\r\n")
        r.set("empty", b"")
        r.set("int", -128)
        r.set("repeated", b"rdb-compression" * 1200)
        r.rpush("list", b"first", -250, b"last" * 700, b"\x00", 4095, 1000000000000)
        r.sadd("intset", -32000, 3, 4000000000)
        for count in (2, 8):
            fields = {f"key:{i}": f"value:{i}" for i in range(count)}
            r.hset(f"h{count}", mapping=fields)
            r.sadd(f"s{count}", *fields)
            r.zadd(f"z{count}", {field: i + 0.125 for i, field in enumerate(fields)})
        deadline = int(time.time()*1000) + 300000
        r.pexpireat("list", deadline)
        keys = sorted(r.keys())
        expected = {k: read(r, k) for k in keys}
        payloads = {k: r.dump(k) for k in keys}
        r.select(7)
        r.set("elsewhere", b"in database seven")
        r.select(0)
        r.save()
        download(source)
        encode("--import-rdb", source, snapshot)
        with process(server, [], env, root / "rivet.log") as child, redis.Redis(port=rp,protocol=2) as c:
            wait_for(c.ping, [child])
            assert c.pexpiretime("list") == deadline
            assert sorted(c.keys()) == keys
            for key, payload in payloads.items():
                assert read(c, key) == expected[key]
                c.restore(b"from-redis", 0, payload, replace=True)
                assert read(c, b"from-redis") == expected[key]
                r.restore(b"from-rivet", 0, c.dump(key), replace=True)
                assert read(r, b"from-rivet") == expected[key]
            c.set("busy", "old")
            try:
                c.restore("busy", 0, b"damaged", replace=True)
            except redis.ResponseError:
                assert c.get("busy") == b"old"
            else:
                raise AssertionError("invalid dump replaced key")
            c.restore("busy", 1, payloads[b"int"], replace=True, absttl=True)
            assert not c.exists("busy")
            c.delete(b"from-redis")
            assert c.save()
        encode("--export-rdb", snapshot, output)
        r.xadd("stream", {b"field": b"value"})
        r.save()
        incompatible = root / "unsupported.rdb"
        download(incompatible)
        rejected = root / "unsupported.rvt"
        result = subprocess.run([server, "--import-rdb", incompatible, rejected], capture_output=True)
        assert result.returncode and not rejected.exists()
    with reference(runtime, image, output) as (r, _):
        assert sorted(r.keys()) == keys
        if version >= (7, 0):
            assert r.pexpiretime("list") == deadline
        else:
            assert abs(r.pttl("list") + int(time.time()*1000) - deadline) < 1000
        for key in keys:
            assert read(r, key) == expected[key]
        r.select(7)
        assert r.get("elsewhere") == b"in database seven"
    print(f"{image}: {len(keys)} values, compact and expanded encodings, multi-DB TTL, DUMP/RESTORE and bidirectional RDB passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", default="podman")
    parser.add_argument("--image", default="docker.io/library/redis:8.0.4")
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.runtime, args.image, args.server.resolve(), Path(tmp))
