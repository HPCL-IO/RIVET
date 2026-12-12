"""Round-trip Redis dump payloads and RDB files using isolated reference servers."""
import argparse
import os
import secrets
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import redis
from verify_network import port, process, wait_for


@contextmanager
def reference(runtime, image, rdb=None):
    if runtime is None:
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            dump = folder / "dump.rdb"
            if rdb:
                shutil.copyfile(rdb, dump)
            number = port()
            options = ["--bind", "127.0.0.1", "--port", str(number), "--dir", tmp,
                       "--save", "", "--appendonly", "no"]
            with process(image, options, os.environ, folder / "reference.log") as child, redis.Redis(
                    port=number, protocol=2, socket_connect_timeout=1, socket_timeout=5) as client:
                wait_for(client.ping, [child])
                yield client, lambda path: shutil.copyfile(dump, path)
        return
    name = "rivet-rdb-" + secrets.token_hex(6)
    def cli(*args):
        return subprocess.check_output([runtime, *map(str, args)], text=True).strip()
    listen = port()
    cli("create", "--name", name, "-p", f"127.0.0.1:{listen}:6379", "-v", "/data", image,
        "redis-server", "--save", "", "--appendonly", "no", "--protected-mode", "no")
    try:
        if rdb:
            cli("cp", rdb, f"{name}:/data/dump.rdb")
        cli("start", name)
        host_port = int(cli("port", name, "6379/tcp").split(":")[-1])
        with redis.Redis(port=host_port, protocol=2, socket_connect_timeout=1, socket_timeout=5) as client:
            wait_for(client.ping)
            yield client, lambda path: cli("cp", f"{name}:/data/dump.rdb", path)
    except Exception:
        print(cli("logs", "--tail", "25", name))
        raise
    finally:
        cli("rm", "-fv", name)


def read(c, key, version):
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
    if kind == b"stream":
        c.set_response_callback("XINFO STREAM", lambda value: value)
        def mapping(pairs):
            return dict(zip(pairs[::2], pairs[1::2]))
        stream = mapping(c.execute_command("XINFO STREAM", key, "FULL", "COUNT", 0))
        info = {k: stream[k] for k in (b"length",b"last-generated-id",b"entries")}
        if version >= (7,0):
            for k in (b"entries-added",b"max-deleted-entry-id",b"recorded-first-entry-id"):
                info[k] = stream[k]
        groups = {}
        for data in stream[b"groups"]:
            group = mapping(data)
            details = {k: group[k] for k in (b"last-delivered-id",b"pel-count")}
            if version >= (7,0):
                details[b"entries-read"] = group[b"entries-read"]
            details[b"pending"] = sorted(group[b"pending"])
            owners = {}
            for raw in group[b"consumers"]:
                consumer = mapping(raw)
                delivery = [consumer[b"seen-time"], sorted(consumer[b"pending"])]
                if version >= (7,2):
                    delivery.append(consumer[b"active-time"])
                owners[consumer[b"name"]] = delivery
            details[b"consumers"] = owners
            groups[group[b"name"]] = details
        info[b"groups"] = groups
        return info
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
        stream = b"events"
        r.execute_command("XADD",stream,"1-8","f","v","f","duplicate")
        r.execute_command("XADD",stream,"2-0","f",b"\xff","f","")
        r.execute_command("XADD",stream,"3-7","other","42")
        r.execute_command("XADD",stream,"4-8","other","text")
        r.xgroup_create(stream,"workers","0")
        r.xreadgroup("workers","left",{stream:">"},count=2)
        r.xreadgroup("workers","right",{stream:">"},count=1)
        r.xgroup_createconsumer(stream,"workers","idle")
        r.xclaim(stream,"workers","right",0,["1-8"],time=1234567,retrycount=4)
        r.xdel(stream,"1-8")
        r.xgroup_create(b"empty-stream","empty-group","0",mkstream=True)
        r.xadd(b"wide-ids",{"x":b"data"},id="18446744073709551614-18446744073709551615")
        deadline = int(time.time()*1000) + 300000
        r.pexpireat("list", deadline)
        expiring_hashes = {}
        if version >= (7, 4):
            for key in (b"h2",b"h8"):
                fields = sorted(r.hkeys(key))
                r.execute_command("HPEXPIREAT", key, deadline+12345, "FIELDS", 1, fields[0])
                if key == b"h8":
                    r.execute_command("HPEXPIREAT", key, deadline+98765, "FIELDS", 1, fields[-1])
                expiring_hashes[key] = (fields,r.execute_command("HPEXPIRETIME",key,"FIELDS",len(fields),*fields))
        library = "#!lua name=rdbfixture\nredis.register_function('rdb_key',function(k,a) return redis.call('GET',k[1]) end)"
        if version >= (7, 0):
            r.function_load(library)
        keys = sorted(r.keys())
        expected = {k: read(r, k, version) for k in keys}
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
                assert read(c, key, version) == expected[key]
                c.restore(b"from-redis", 0, payload, replace=True)
                assert read(c, b"from-redis", version) == expected[key]
                r.restore(b"from-rivet", 0, c.dump(key), replace=True)
                assert read(r, b"from-rivet", version) == expected[key]
                if key in expiring_hashes:
                    fields, times = expiring_hashes[key]
                    for target, name in ((c,key),(c,b"from-redis"),(r,b"from-rivet")):
                        assert target.execute_command("HPEXPIRETIME",name,"FIELDS",len(fields),*fields) == times
            if version >= (7, 0):
                assert c.fcall("rdb_key", 1, "int") == b"-128"
            if version >= (8,10):
                assert r.execute_command("XNACK",stream,"workers","SILENT","IDS",1,"3-7") == 1
                c.set("unchanged", "before")
                try:
                    c.restore("unchanged",0,r.dump(stream),replace=True)
                except redis.ResponseError:
                    assert c.get("unchanged") == b"before"
                else:
                    raise AssertionError("unowned delivery was accepted")
                c.delete("unchanged")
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
        incompatible = root / "unsupported.rdb"
        incompatible.write_bytes(b"REDIS0009" + bytes((8,1,107,255)) + bytes(8))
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
            assert read(r, key, version) == expected[key]
        if version >= (7, 0):
            assert r.fcall("rdb_key", 1, "int") == b"-128"
        for key,(fields,times) in expiring_hashes.items():
            assert r.execute_command("HPEXPIRETIME",key,"FIELDS",len(fields),*fields) == times
        r.select(7)
        assert r.get("elsewhere") == b"in database seven"
    print(f"{image}: {len(keys)} values, compact and expanded encodings, multi-DB TTL, DUMP/RESTORE and bidirectional RDB passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", default="podman")
    parser.add_argument("--image", default="docker.io/library/redis:8.0.4")
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", help="local redis-server executable in place of a container")
    args = parser.parse_args()
    if args.redis_server:
        args.runtime, args.image = None, args.redis_server
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.runtime, args.image, args.server.resolve(), Path(tmp))
