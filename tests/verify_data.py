"""Compare data commands with a disposable Redis reference using binary values."""
import argparse
import os
from pathlib import Path
import random
import tempfile
from uuid import uuid4

import redis
from verify_network import port, process, wait_for


def compare(r, ref):
    prefix = "test-" + uuid4().hex
    keys = [f"{prefix}-{i}" for i in range(8)]
    source, other, dest, geo = keys[:4]
    rng = random.Random(20261212)
    checks = 0

    def same(*args):
        nonlocal checks
        expected = ref.execute_command(*args)
        actual = r.execute_command(*args)
        assert actual == expected, (args, actual, expected)
        checks += 1
        return actual

    try:
        for _ in range(40):
            raw = rng.randbytes(rng.randrange(1, 60))
            same("SET", source, raw)
            for _ in range(8):
                lo, hi = rng.randrange(-70, 70), rng.randrange(-70, 70)
                same("GETRANGE", source, lo, hi)
                for mode in ["BYTE", "BIT"]:
                    same("BITCOUNT", source, lo, hi, mode)
                    same("BITPOS", source, rng.randrange(2), lo, hi, mode)
            for typ in ["u1", "i4", "u31", "i64"]:
                for mode in ["WRAP", "SAT", "FAIL"]:
                    at = rng.randrange(32)
                    same("BITFIELD", source, "SET", typ, at, -3, "OVERFLOW", mode,
                         "INCRBY", typ, at, 12345, "GET", typ, at)
                    same("BITFIELD_RO", source, "GET", typ, "#1")
            same("SETBIT", source, 73, 1)
            same("GETBIT", source, 73)
            same("SETRANGE", source, 7, b"\x00\xff")
            same("SET", other, rng.randbytes(24))
            for op in ["XOR", "OR", "AND"]:
                same("BITOP", op, dest, source, other)
                same("GET", dest)
        same("SET", source, "ohmytext")
        same("SET", other, "mynewtext")
        for opts in [(), ("LEN",), ("IDX", "MINMATCHLEN", 2, "WITHMATCHLEN")]:
            same("LCS", source, other, *opts)
        same("DEL", source, other, dest)
        for n in ["0.1", "0.2", "-0.3", "1e300", "-1e300", "1e-18", "0x1.8p+2"]:
            same("INCRBYFLOAT", source, n)
            same("GET", source)
            same("HINCRBYFLOAT", other, "n", n)
            same("HGET", other, "n")
        same("DEL", source, other)
        same("SADD", source, b"b", b"a")
        same("SADD", other, b"c", b"b")
        for op in ["SINTER", "SUNION", "SDIFF"]:
            same(op, source, other)
            same(op + "STORE", dest, source, other)
        same("SINTERCARD", 2, source, other, "LIMIT", 1)
        same("SMOVE", source, other, b"a")
        same("SMISMEMBER", other, b"a", b"x")
        same("COPY", other, dest, "REPLACE")
        same("RENAMENX", dest, other)
        same("RENAME", dest, source)
        same("DEL", source, other)
        same("RPUSH", source, "11", "2", "-3", "2")
        for opts in [(), ("ALPHA",), ("DESC", "LIMIT", 1, 2), ("BY", "nosort", "DESC")]:
            same("SORT", source, *opts)
            same("SORT_RO", source, *opts)
        pattern = prefix + "-sort:*"
        for member in ["11", "-3"]:
            name = pattern.replace("*", member)
            keys.append(name)
            same("HSET", name, "weight", 12 - int(member))
        for opts in [(), ("LIMIT", 1, 2), ("STORE", dest)]:
            same("SORT", source, "BY", pattern + "->weight", "GET", "#", "GET", pattern + "->weight", *opts)
        same("LRANGE", dest, 0, -1)
        same("SORT", source, "BY", "nosort", "LIMIT", 0, 0, "STORE", dest)
        same("DEL", source, other)
        for count in [0, 3, 90, 600, 2500]:
            members = [rng.randbytes(12) for _ in range(count)]
            same("PFADD", source, *members)
            same("PFCOUNT", source)
            if members:
                r.set(other, ref.get(source))
                ref.set(other, r.get(source))
                same("PFCOUNT", other)
                same("PFMERGE", other, source)
                same("PFCOUNT", source, other)
        same("GEOADD", geo, 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania")
        same("GEOHASH", geo, "Palermo", "Catania", "absent")
        same("GEODIST", geo, "Palermo", "Catania", "km")
        same("GEOSEARCH", geo, "FROMMEMBER", "Palermo", "BYRADIUS", 200, "km", "ASC", "WITHHASH", "WITHDIST")
        same("GEOSEARCHSTORE", dest, geo, "FROMLONLAT", 15, 37, "BYBOX", 300, 300, "km", "COUNT", 1)
        same("ZRANGE", dest, 0, -1, "WITHSCORES")
        return checks
    finally:
        ref.delete(*keys)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--reference-port", type=int, required=True)
    args = p.parse_args()
    ref = redis.Redis(port=args.reference_port, db=11, protocol=2)
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while rp == np:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}")
        with process(args.server.resolve(), [], env, Path(tmp) / "server.log") as child:
            r = redis.Redis(port=rp, protocol=2)
            wait_for(r.ping, [child])
            print(f"{compare(r, ref)} data command comparisons passed against Redis {ref.info('server')['redis_version']}")
