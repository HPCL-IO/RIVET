"""Compare sorted set commands across an isolated RIVET and a Redis reference."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
import random
import secrets
import tempfile

import redis
from verify_network import port, process, wait_for


@contextmanager
def connection(r):
    conn = r.connection_pool.get_connection()
    try:
        def call(*args):
            conn.send_command(*args)
            try:
                return conn.read_response()
            except redis.ResponseError as error:
                return ("error", "WRONGTYPE" if "wrong kind of value" in str(error) else "ERR")
        yield call
    finally:
        r.connection_pool.release(conn)


def compare(local, reference, prefix):
    rng = random.Random(1212)
    primary, other, dest, lex, members, missing = [prefix + b":" + name for name in
                                                    (b"first", b"other", b"out", b"lex", b"set", b"none")]
    count = 0
    with connection(reference) as oracle, connection(local) as actual:
        def check(*command):
            nonlocal count
            expected, received = oracle(*command), actual(*command)
            assert received == expected, (command, received, expected)
            count += 1

        check("DEL", primary, other, dest, lex, members, missing)
        check("ZADD", primary, "0.1", b"decimal", "1e-10", b"small", "1e25", b"large", "inf", b"inf")
        check("ZRANGE", primary, 0, -1, "WITHSCORES")
        check("ZADD", primary, "0x1.000000000000080001p0", "hex")
        check("ZADD", primary, "1e-999", "underflow")
        check("ZSCORE", primary, "hex")
        check("ZADD", other, 1, b"only", -1, b"decimal", -3, b"large")
        check("SADD", members, "decimal", "only", b"\xff\0")
        aggregates = ["SUM", "MIN", "MAX"]
        if oracle("ZUNION", 1, primary, "AGGREGATE", "COUNT") != ("error", "ERR"):
            aggregates.append("COUNT")
        check("ZADD", primary, "CH", 7, "dup", 3, "dup", 3, "dup", 9, "dup")
        check("ZADD", primary, "INCR", "-inf", "inf")
        check("ZADD", primary, 5, "uncommitted", "nan", "invalid")
        check("ZSCORE", primary, "uncommitted")
        options = [[], ["CH"], ["NX"], ["XX"], ["LT"], ["GT"], ["XX", "GT"],
                   ["CH", "XX", "LT"], ["INCR"], ["INCR", "NX"], ["INCR", "GT"]]
        pool = [bytes([i, 0, 255]) for i in range(20)]
        for _ in range(150):
            key = rng.choice((primary, other))
            value = rng.choice(pool)
            check("ZADD", key, *rng.choice(options), rng.randint(-3, 5), value)
            check("ZRANK", key, value, "WITHSCORE")
            check("ZREVRANK", key, value)
        check("ZMSCORE", primary, *pool)
        check("ZINCRBY", primary, -5, pool[0])
        check("ZCARD", primary)
        for key in (primary, missing):
            for start, end in [(0, -1), (-9, -3), (10, 1), (-99, 2), (-1, -99), (500, 999)]:
                for rev in ([], ["REV"]):
                    check("ZRANGE", key, start, end, *rev, "WITHSCORES")
                check("ZREVRANGE", key, start, end)
            for low, high in [("-inf", "+inf"), ("(1", "2"), ("(-1", "(4"), ("4", "3"), ("1", "(1")]:
                check("ZCOUNT", key, low, high)
                for off, n in [(0, -1), (1, 2), (0, 0), (-1, 4), (100, 3)]:
                    check("ZRANGE", key, low, high, "BYSCORE", "LIMIT", off, n)
                    check("ZRANGEBYSCORE", key, low, high, "WITHSCORES", "LIMIT", off, n)
                    check("ZREVRANGEBYSCORE", key, high, low, "LIMIT", off, n)
                    check("ZRANGE", key, high, low, "BYSCORE", "REV", "LIMIT", off, n)
        check("ZADD", lex, *[part for m in pool for part in (0, m)])
        for low, high in [(b"-", b"+"), (b"[" + pool[0], b"(" + pool[-1]), (b"[", b"["), (b"+", b"-")]:
            check("ZLEXCOUNT", lex, low, high)
            check("ZRANGEBYLEX", lex, low, high, "LIMIT", 2, -1)
            check("ZREVRANGEBYLEX", lex, high, low)
            check("ZRANGE", lex, high, low, "BYLEX", "REV", "LIMIT", 2, 2)
        for term in ("ZUNION", "ZINTER", "ZDIFF"):
            for keys in [(primary, other), (other, members), (primary, missing), (primary, primary, other)]:
                check(term, len(keys), *keys, "WITHSCORES")
                check(term + "STORE", dest, len(keys), *keys)
                check("ZRANGE", dest, 0, -1, "WITHSCORES")
                if term != "ZDIFF":
                    for agg in aggregates:
                        check(term, len(keys), *keys, "WEIGHTS", *range(len(keys)), "AGGREGATE", agg, "WITHSCORES")
        for limit in [0, 1, 3, 100]:
            check("ZINTERCARD", 2, primary, other, "LIMIT", limit)
        check("ZSCAN", lex, 0, "MATCH", b"\x01*")
        check("ZMPOP", 2, missing, other, "MAX", "COUNT", 2)
        check("BZMPOP", .01, 1, other, "MIN")
        check("ZRANGESTORE", dest, primary, "+inf", "(-2", "BYSCORE", "REV", "LIMIT", 2, 3)
        check("ZRANGE", dest, 0, -1, "WITHSCORES")
        check("ZPOPMIN", dest)
        check("ZPOPMAX", primary, 3)
        check("ZREM", primary, "inf", *pool[:3])
        check("ZREMRANGEBYRANK", primary, -3, -1)
        check("ZREMRANGEBYSCORE", other, -1, "(2")
        check("ZREMRANGEBYLEX", lex, b"(" + pool[1], b"[" + pool[6])
        check("ZUNIONSTORE", primary, 2, primary, other)
        check("ZRANGE", primary, 0, -1, "WITHSCORES")
        check("SET", missing, "string")
        check("ZINTERSTORE", dest, 2, primary, missing)
        check("ZRANGE", dest, 0, -1)
        check("DEL", primary, other, dest, lex, members, missing)
    return count


def blocking(r, key):
    with connection(r) as list_call, connection(r) as sorted_call, ThreadPoolExecutor(2) as pool:
        list_waiter = pool.submit(list_call, "BLPOP", key, 20)
        wait_for(lambda: r.info("clients")["blocked_clients"] == 1)
        sorted_waiter = pool.submit(sorted_call, "BZPOPMIN", key, key, 20)
        wait_for(lambda: r.info("clients")["blocked_clients"] == 2)
        assert r.zadd(key, {"alpha": 2}) == 1
        assert sorted_waiter.result(4) == [key, b"alpha", b"2"]
        assert r.rpush(key, b"item") == 1
        assert list_waiter.result(4) == [key, b"item"]
        later = key + b":later"
        waiter = pool.submit(sorted_call, "BZMPOP", 20, 2, key, later, "MAX", "COUNT", 2)
        wait_for(lambda: r.info("clients")["blocked_clients"] == 1)
        with r.pipeline() as tx:
            tx.zadd(later, {"other": 3}).zadd(key, {"low": 1, "high": 7}).execute()
        assert waiter.result(4) == [key, [[b"high", b"7"], [b"low", b"1"]]]
        assert r.zrandmember(later) == b"other"
        with connection(r) as call:
            assert call("ZRANDMEMBER", later, -2, "WITHSCORES") == [b"other", b"3", b"other", b"3"]
        assert r.delete(later) == 1
    assert r.bzpopmax([key], 0.01) is None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--reference-port", type=int, required=True)
    args = parser.parse_args()
    prefix = b"rivet-zset-" + secrets.token_hex(8).encode()
    count = 0
    rp, np = port(), port()
    while np == rp:
        np = port()
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_SNAPSHOT=str(Path(tmp) / "db.rvt"))
        local = redis.Redis(port=rp, db=10, protocol=2, socket_timeout=5)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(local.ping, [child])
            for protocol in [2, 3]:
                r = redis.Redis(port=rp, db=10, protocol=protocol, socket_timeout=5)
                ref = redis.Redis(port=args.reference_port, db=10, protocol=protocol, socket_timeout=5)
                count += compare(r, ref, prefix)
            blocking(local, prefix)
            assert local.zadd(prefix, {"a": 7.25, "b": -3, b"\xff": "-inf"}) == 3
            assert local.eval("return redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')", 1, prefix) == [b"\xff", b"-inf", b"b", b"-3", b"a", b"7.25"]
            assert local.pexpire(prefix, 120000)
            expires = local.pexpiretime(prefix)
            assert local.save()
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(local.ping, [child])
            assert local.zrange(prefix, 0, -1, withscores=True) == [(b"\xff", -float("inf")), (b"b", -3.0), (b"a", 7.25)]
            assert local.pexpiretime(prefix) == expires
    print(f"{count} sorted set responses matched across RESP2 and RESP3. Blocking and snapshot recovery passed.")


if __name__ == "__main__":
    main()
