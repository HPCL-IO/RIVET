"""Compare hash field expirations, conditional writes and on-disk recovery."""
import argparse
import os
from pathlib import Path
import random
import secrets
import tempfile
import time

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def compare(local, ref, key):
    future = int(time.time()) * 1000 + 3_600_101
    n = 0
    fields = [b"counter", b"other", b"\x00\xff", b""]
    with connection(local) as actual, connection(ref) as oracle:
        def check(*args):
            nonlocal n
            left, right = actual(*args), oracle(*args)
            assert left == right, (args, left, right)
            n += 1

        check("HSET", key, fields[0], 1, fields[1], b"value")
        for op in ["HPEXPIRETIME", "HEXPIRETIME", "HPERSIST"]:
            check(op, key, "FIELDS", 3, fields[0], fields[0], fields[2])
        for condition in [[], ["XX"], ["NX"], ["LT"], ["GT"]]:
            for delta in [0, 1000, -1000]:
                check("HPEXPIREAT", key, future + delta, *condition, "FIELDS", 3, fields[0], fields[0], fields[2])
                check("HEXPIRETIME", key, "FIELDS", 1, fields[0])
        check("HINCRBY", key, fields[0], 10)
        check("HINCRBYFLOAT", key, fields[0], "0.5")
        check("HPEXPIRETIME", key, "FIELDS", 1, fields[0])
        check("HSETNX", key, fields[0], 20)
        check("HPEXPIRETIME", key, "FIELDS", 1, fields[0])
        check("HSET", key, fields[0], 11)
        check("HPEXPIRETIME", key, "FIELDS", 1, fields[0])
        for args in [("EX", -1), ("PXAT", 1 << 46), ("KEEPTTL", "KEEPTTL"), ("FXX", "FNX")]:
            check("HSETEX", key, *args, "FIELDS", 1, fields[0], 10)
        rng = random.Random(1212)
        for _ in range(140):
            op = rng.choice(["HSETEX", "HGETEX", "HGETDEL", "HPEXPIREAT", "HPERSIST"])
            names = rng.choices(fields, k=rng.randrange(1, 5))
            if op == "HSETEX":
                opt = rng.choice([[], ["FXX"], ["FNX"]]) + rng.choice([[], ["KEEPTTL"], ["PXAT", future], ["PXAT", 1]])
                args = [v for f in names for v in [f, rng.randrange(15)]]
            elif op == "HGETEX":
                opt = rng.choice([[], ["PERSIST"], ["PXAT", future], ["PXAT", 1]])
                args = names
            elif op == "HPEXPIREAT":
                opt = [rng.choice([1, future])] + rng.choice([[], ["NX"], ["GT"], ["LT"], ["XX"]])
                args = names
            else:
                opt, args = [], names
            check(op, key, *opt, "FIELDS", len(names), *args)
            check("HPEXPIRETIME", key, "FIELDS", len(fields), *fields)
            check("HMGET", key, *fields)
        check("DEL", key)
    return n


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--reference-port", required=True, type=int)
    args = parser.parse_args()
    key = b"rivet-hfe-" + secrets.token_hex(12).encode()
    n = 0
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while np == rp:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_SNAPSHOT=str(Path(tmp) / "db.rvt"))
        local = redis.Redis(port=rp, db=10, protocol=2, socket_timeout=5)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(local.ping, [child])
            for proto in [2, 3]:
                r = redis.Redis(port=rp, db=10, protocol=proto, socket_timeout=5)
                ref = redis.Redis(port=args.reference_port, db=10, protocol=proto, socket_timeout=5)
                n += compare(r, ref, key)
            future = int(time.time() * 1000) + 60_000
            local.hset(key, mapping={"persist": "v", "expire": "x"})
            local.execute_command("HPEXPIREAT", key, future, "FIELDS", 1, "expire")
            assert local.copy(key, key + b"-copy")
            assert local.rename(key + b"-copy", key + b"-renamed")
            assert local.execute_command("HPEXPIRETIME", key + b"-renamed", "FIELDS", 1, "expire") == [future]
            epoch, rev = local.execute_command("RVREV")
            assert local.execute_command("HSETEX", key + b"-short", "PX", 50, "FIELDS", 1, "x", "y") == 1
            wait_for(lambda: any(row[1:] == [key + b"-short", None] for row in local.execute_command("RVCHANGES", epoch, rev, 20)))
            assert local.save()
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(local.ping, [child])
            assert local.execute_command("HPEXPIRETIME", key, "FIELDS", 2, "expire", "persist") == [future, -1]
            assert local.execute_command("HPEXPIRE", key, 0, "FIELDS", 1, "expire") == [2]
            assert local.hgetall(key) == {b"persist": b"v"}
    print(f"{n} hash field responses matched across RESP2 and RESP3. Active expiry, copy, rename and recovery passed.")


if __name__ == "__main__":
    main()
