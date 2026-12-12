"""Exercise Redis stream reads, pending delivery, ownership transfer and recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import secrets
import tempfile

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def compare(local, reference, key, extended):
    n = 0
    with connection(local) as actual, connection(reference) as oracle:
        def check(*args):
            nonlocal n
            received, expected = actual(*args), oracle(*args)
            assert received == expected, (args, received, expected)
            n += 1

        check("XADD", key, "NOMKSTREAM", "1-0", b"field", b"v")
        check("XREAD", "STREAMS", key, "0")
        check("XGROUP", "CREATE", key, "g", 0, "MKSTREAM")
        check("XGROUP", "CREATE", key, "g", 0)
        check("XGROUP", "CREATECONSUMER", key, "g", "empty")
        check("XADD", key, "0-0", "f", "bad")
        for i in range(1, 6):
            check("XADD", key, i, b"f", b"\xff", b"f", bytes([i, 0]))
            check("XADD", key, f"{i}-*", b"v", i)
        for start, stop in [("-", "+"), ("2", "3"), ("(2-0", "(4-0"), ("0", "1"), ("(0-0", "(0-0")]:
            check("XRANGE", key, start, stop, "COUNT", 3)
            check("XREVRANGE", key, stop, start, "COUNT", 3)
        check("XREAD", "COUNT", 2, "STREAMS", key, 0)
        check("XREAD", "STREAMS", key, "$")
        check("XREADGROUP", "GROUP", "g", "alice", "COUNT", 4, "STREAMS", key, ">")
        check("XREADGROUP", "GROUP", "g", "alice", "COUNT", 2, "STREAMS", key, "1-0")
        check("XPENDING", key, "g")
        check("XACK", key, "g", "1-0", "1-0")
        check("XCLAIM", key, "g", "bob", 0, "2-0", "JUSTID")
        check("XCLAIM", key, "g", "bob", 0, "2-1", "RETRYCOUNT", 10)
        check("XDEL", key, "1-1")
        check("XREADGROUP", "GROUP", "g", "alice", "STREAMS", key, 0)
        check("XAUTOCLAIM", key, "g", "charlie", 0, "0-0", "COUNT", 2, "JUSTID")
        check("XAUTOCLAIM", key, "g", "charlie", 0, "0-0", "COUNT", 20)
        check("XPENDING", key, "g")
        check("XREADGROUP", "GROUP", "g", "charlie", "NOACK", "COUNT", 2, "STREAMS", key, ">")
        check("XTRIM", key, "MINID", "=", "3-1")
        check("XADD", key, "MAXLEN", "=", 3, "6-0", "f", "v")
        check("XRANGE", key, "-", "+")
        check("XLEN", key)
        check("XGROUP", "SETID", key, "g", "$", "ENTRIESREAD", 11)
        check("XGROUP", "SETID", key, "g", "-")
        check("XGROUP", "SETID", key, "g", "+")
        check("XGROUP", "SETID", key, "g", "$", "ENTRIESREAD", 11)
        check("XGROUP", "DELCONSUMER", key, "g", "charlie")
        check("XGROUP", "DESTROY", key, "g")
        check("DEL", key)
        if extended:
            check("XGROUP", "CREATE", key, "g", 0, "MKSTREAM")
            check("XGROUP", "CREATE", key, "h", 0)
            for i in range(1, 6):
                check("XADD", key, i, "f", i)
            for group in ["g", "h"]:
                check("XREADGROUP", "GROUP", group, "owner", "STREAMS", key, ">")
                check("XACK", key, group, "3-0")
            check("XTRIM", key, "MAXLEN", 4, "ACKED")
            check("XRANGE", key, "-", "+")
            check("XDEL", key, "1-0")
            check("XACKDEL", key, "g", "ACKED", "IDS", 2, "1-0", "2-0")
            check("XACKDEL", key, "h", "ACKED", "IDS", 2, "1-0", "2-0")
            check("XDELEX", key, "DELREF", "IDS", 2, "4-0", "5-0")
            check("XPENDING", key, "h")
            check("DEL", key)
    return n


def blocked(r, key):
    with connection(r) as first, connection(r) as second, ThreadPoolExecutor(2) as pool:
        r.xgroup_create(key, "g", id="0", mkstream=True)
        one = pool.submit(first, "XREADGROUP", "GROUP", "g", "one", "COUNT", 1, "BLOCK", 20000, "STREAMS", key, ">")
        wait_for(lambda: r.info("clients")["blocked_clients"] == 1)
        both = pool.submit(second, "XREAD", "BLOCK", 20000, "STREAMS", key, "$")
        wait_for(lambda: r.info("clients")["blocked_clients"] == 2)
        assert r.xadd(key, {"k": "v"}, id="1-0") == b"1-0"
        expect = [[key, [[b"1-0", [b"k", b"v"]]]]]
        assert one.result(4) == both.result(4) == expect
        destroyed = pool.submit(first, "XREADGROUP", "GROUP", "g", "one", "BLOCK", 20000, "STREAMS", key, ">")
        wait_for(lambda: r.info("clients")["blocked_clients"] == 1)
        assert r.xgroup_destroy(key, "g")
        assert destroyed.result(3) == ("error", "ERR")
        assert r.xread({key: "$"}, block=10) == []


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--reference-port", type=int, required=True)
    args = p.parse_args()
    key = b"rivet-stream-" + secrets.token_hex(10).encode()
    count = 0
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while rp == np:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_SNAPSHOT=str(Path(tmp) / "db.rvt"))
        local = redis.Redis(port=rp, db=10, protocol=2, socket_timeout=6)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(local.ping, [child])
            for proto in [2, 3]:
                r = redis.Redis(port=rp, db=10, protocol=proto, socket_timeout=5)
                ref = redis.Redis(port=args.reference_port, db=10, protocol=proto, socket_timeout=5)
                version = tuple(map(int, ref.info("server")["redis_version"].split(".")[:2]))
                count += compare(r, ref, key, version >= (8, 2))
            blocked(local, key)
            local.xgroup_create(key, "g", id="0")
            local.xreadgroup("g", "reader", {key: ">"})
            assert local.xpending(key, "g")["pending"] == 1
            assert local.save()
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(local.ping, [child])
            assert local.xpending(key, "g")["pending"] == 1
            assert local.xreadgroup("g", "reader", {key: "0"}) == [[key, [(b"1-0", {b"k": b"v"})]]]
            assert local.xack(key, "g", "1-0") == 1
    print(f"{count} stream responses matched across RESP2 and RESP3. Blocking and snapshot recovery passed.")


if __name__ == "__main__":
    main()
