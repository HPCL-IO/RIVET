"""Uses a disposable, empty Redis 7+ with databases 13 and 14 and a fresh RIVET process."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile

import redis
from verify_network import companion, port, process, test_lists, test_redis, wait_for

MIGRATE = None


def endpoint(client):
    options = client.connection_pool.connection_kwargs
    host = options.get("host", "localhost")
    return "127.0.0.1" if host == "localhost" else host, options.get("port", 6379)


def database(client):
    return client.connection_pool.connection_kwargs.get("db", 0)


def migrate(source, target, db):
    env = dict(os.environ, **{name: "redis://%s:%d" % endpoint(client)
                              for name, client in (("RIVET_SOURCE_URL", source), ("RIVET_TARGET_URL", target))})
    result = subprocess.run([str(MIGRATE), "--db", str(db), "--skip-search-indexes"], env=env,
                            capture_output=True, text=True)
    if result.returncode:
        raise ValueError(result.stderr.strip() or f"rivet-migrate exited with {result.returncode}")
    copied = re.fullmatch(r"Copied (\d+) keys\. Both directions verified\.\s*", result.stdout)
    assert copied, result.stdout
    return int(copied.group(1))


def copy(source, target):
    db, other = database(source), database(target)
    if db == other:
        return migrate(source, target, db)
    assert endpoint(source) != endpoint(target), "swapping databases would also move the source"
    target.swapdb(db, other)
    try:
        return migrate(source, target, db)
    finally:
        target.swapdb(db, other)


def main():
    global MIGRATE
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--reference-port", type=int, required=True)
    args = parser.parse_args()
    MIGRATE = companion(args.server, "rivet-migrate")
    source = redis.Redis(port=args.reference_port, db=13, protocol=2)
    rollback = redis.Redis(port=args.reference_port, db=14, protocol=2)
    assert not source.dbsize() and not rollback.dbsize(), "use new, empty test databases"
    test_redis(source, redis.Redis(port=args.reference_port, db=13, protocol=3))
    test_lists(source, redis.Redis(port=args.reference_port, db=13, protocol=3))
    rp, np = port(), port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}")
    with tempfile.TemporaryDirectory() as tmp, process(args.server.resolve(), [], env, Path(tmp) / "server.log") as child:
        target = redis.Redis(port=rp, db=13, protocol=2)
        wait_for(target.ping, [child])
        source.set(b"absolute-ttl", b"survives", ex=120)
        source.rpush(b"ordered", b"a", b"\x00\xff", b"a")
        source.zadd(b"ranks", {b"\xff": 1e-10, b"a": 3.5, b"b": 3.5})
        source.pexpireat(b"ranks", source.pexpiretime("absolute-ttl"))
        source.xadd(b"activity", {b"k": b"first"}, id="1-0")
        source.execute_command("XADD", "activity", "2-0", "k", "second", "k", "duplicate")
        source.xgroup_create("activity", "workers", id="0")
        source.xreadgroup("workers", "reader", {"activity": ">"})
        source.xtrim("activity", minid="2-0", approximate=False)
        source.xgroup_createconsumer("activity", "workers", "idle")
        source.pexpireat("activity", source.pexpiretime("absolute-ttl"))
        field_time = source.pexpiretime("absolute-ttl") - 10_000
        try:
            source.execute_command("JSON.GET", "json-document")
            json_supported = True
        except redis.ResponseError:
            json_supported = False
        if json_supported:
            source.execute_command("JSON.SET", "json-document", "$", '{"a":[1,2.5,null],"s":"two"}')
            source.pexpireat("json-document",field_time)
        hfe = tuple(map(int, source.info("server")["redis_version"].split(".")[:2])) >= (7, 4)
        if hfe:
            source.hset("field-times", mapping={b"keep": b"v", b"clock\xff": b"\x00"})
            source.execute_command("HPEXPIREAT", "field-times", field_time, "FIELDS", 1, b"clock\xff")
        assert copy(source, target) > 0
        assert copy(source, target) == 0
        assert copy(target, rollback) > 0
        if json_supported:
            assert rollback.execute_command("JSON.GET", "json-document") == source.execute_command("JSON.GET", "json-document")
            assert rollback.pexpiretime("json-document") == field_time
        assert rollback.lrange(b"ordered", 0, -1) == [b"a", b"\x00\xff", b"a"]
        assert rollback.zrange(b"ranks", 0, -1, withscores=True) == [(b"\xff", 1e-10), (b"a", 3.5), (b"b", 3.5)]
        assert rollback.pexpiretime(b"ranks") == source.pexpiretime(b"ranks")
        assert rollback.pexpiretime("activity") == source.pexpiretime("activity")
        assert rollback.xpending("activity", "workers") == source.xpending("activity", "workers")
        assert rollback.xack("activity", "workers", "1-0", "2-0") == 2
        if hfe:
            assert rollback.execute_command("HPEXPIRETIME", "field-times", "FIELDS", 2, b"keep", b"clock\xff") == [-1, field_time]
        assert source.pexpiretime("absolute-ttl") == target.pexpiretime("absolute-ttl") == rollback.pexpiretime("absolute-ttl")
        target.set("cas", "different")
        try:
            copy(source, target)
        except ValueError as error:
            assert "conflicting" in str(error) and target.get("cas") == b"different"
        else:
            raise AssertionError("conflicting destination was overwritten")
    print(f"Redis {source.info('server')['redis_version']}: reference contracts, migration, retry, exact TTLs, rollback and conflict handling passed")


if __name__ == "__main__":
    main()

