"""Compare RedisJSON commands, cross-restore object dumps, and recover a document."""
import argparse
import json
import os
from pathlib import Path
import random
import secrets
import subprocess
import tempfile

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def compare(local, reference, key, newest):
    count = 0
    with connection(local) as actual, connection(reference) as oracle:
        def check(*args):
            nonlocal count
            left, right = actual(*args), oracle(*args)
            if args[0] in ["JSON.GET", "JSON.NUMINCRBY", "JSON.NUMMULTBY", "JSON.NUMPOWBY"] and isinstance(left, bytes) and isinstance(right, bytes):
                left, right = json.loads(left), json.loads(right)
            assert left == right, (args, left, right)
            count += 1

        seed = {"a": [1, 4, 7], "mixed": [True, None, "hé", {"k": "v"}, [2, 3], [7], 4.5],
                "rows": [{"v": 7}, {"v": -1}, {"v": 13}], "a.b": {"q/u": "~"}, "s": "x", "large": 2**54}
        other = key + b":other"
        check("JSON.GET", key)
        check("JSON.SET", key, "$", json.dumps(seed))
        check("TYPE", key)
        check("JSON.SET", key, "$.absent", "null", "XX")
        check("JSON.SET", key, "$.absent", "false", "NX")
        for p in [".", "$", "$.a[1]", "a[-1]", ".rows[*].v", "$.rows[*].v", "$['a.b']['q/u']",
                  "$.a[0,2]", "$..v", "$.a[::-1]", "$.a[::2]", "$.rows[?(@.v > 2)].v", "$.rows[?(@.v > $.a[1])].v", "$.missing", ".missing"]:
            for op in ["JSON.GET", "JSON.TYPE", "JSON.ARRLEN", "JSON.OBJLEN", "JSON.STRLEN", "JSON.OBJKEYS", "JSON.RESP"]:
                check(op, key, p)
        check("JSON.GET", key, ".absent", "$.missing", "$.a")
        check("JSON.GET", key, "INDENT", "  ", "SPACE", " ", "NEWLINE", "\n", "$.rows")
        for op, args in [
            ("JSON.NUMINCRBY", ["$.mixed[*]", 1]),
            ("JSON.NUMMULTBY", [".a[*]", 7]),
            ("JSON.TOGGLE", ["$.mixed[*]"]),
            ("JSON.STRAPPEND", ["$.mixed[*]", '"ü"']),
            ("JSON.ARRAPPEND", ["$.mixed[*]", '{"object":1}', "null"]),
            ("JSON.ARRINDEX", ["$.mixed[*]", "null"]),
            ("JSON.ARRINSERT", ["$.a", -1, "10", "3"]),
            ("JSON.ARRTRIM", ["$.a", 1, -2]),
            ("JSON.ARRPOP", ["$.mixed[*]", -10]),
            ("JSON.MERGE", ["$.rows[*]", '{"v":null,"new":true}']),
            ("JSON.CLEAR", ["$.mixed[*]"]),
            ("JSON.FORGET", ["$.rows[0,2]"]),
        ]:
            check(op, key, *args)
            check("JSON.GET", key)
        if newest:
            check("JSON.NUMPOWBY", key, "$.a[*]", 2)
        check("JSON.MSET", key, "$.s", '"new"', other, "$", "[1,2,3]")
        check("JSON.MGET", key, other, "$")
        check("JSON.MSET", key, "$.s", '"wrong"', other, "$[30]", "1")
        check("JSON.GET", key, "$.s")
        multi = ("JSON.MSET", key, "$.new", "{}", key, "$.new.inner", "1", key, "$.s", '"last"')
        if newest:
            check(*multi)
        else:
            assert actual(*multi) is None and oracle(*multi) == b"OK"
        check("JSON.GET", key)
        rng = random.Random(12)
        for _ in range(45):
            pos = rng.randrange(-4, 5)
            op = rng.choice(["JSON.ARRAPPEND", "JSON.ARRINSERT", "JSON.ARRPOP", "JSON.ARRTRIM", "JSON.NUMINCRBY"])
            extra = {"JSON.ARRAPPEND": ["$", str(pos)], "JSON.ARRINSERT": ["$", pos, str(pos)],
                     "JSON.ARRPOP": ["$", pos], "JSON.ARRTRIM": ["$", pos, pos + 3], "JSON.NUMINCRBY": ["$[*]", pos]}[op]
            check(op, other, *extra)
            check("JSON.GET", other)
        check("DEL", key, other)
    return count


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    p.add_argument("--cli", type=Path)
    p.add_argument("--reference-port", required=True, type=int)
    args = p.parse_args()
    key = b"rivet-json-" + secrets.token_hex(12).encode()
    n = 0
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while rp == np:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_SNAPSHOT=str(Path(tmp) / "db.rvt"))
        local = redis.Redis(port=rp, db=10, protocol=2)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(local.ping, [child])
            for proto in [2,3]:
                r = redis.Redis(port=rp, db=10, protocol=proto)
                ref = redis.Redis(port=args.reference_port, db=10, protocol=proto)
                newest = tuple(map(int, ref.info("server")["redis_version"].split(".")[:2])) >= (8,10)
                n += compare(r, ref, key, newest)
            samples = {"a": [1.1,-3.125], "i": [-1001,3000], "l": [2**55,-1], "x": [None,{}, True, 1.5], "u":[2**63]}
            ref.execute_command("JSON.SET", key, "$", json.dumps(samples))
            payload = ref.dump(key)
            assert local.restore(key, 90_000, payload)
            assert json.loads(local.execute_command("JSON.GET", key)) == samples
            assert ref.restore(key, 0, local.dump(key), replace=True)
            assert json.loads(ref.execute_command("JSON.GET", key)) == samples
            assert local.eval_ro("return redis.call('JSON.GET',KEYS[1], '$.i')",1,key) == b"[[-1001,3000]]"
            local.execute_command("ACL","SETUSER","json-reader","on","nopass","+@json","~doc:*")
            assert local.execute_command("ACL","DRYRUN","json-reader","JSON.MGET","doc:one","doc:two","$") == b"OK"
            for invocation in [("JSON.MGET","doc:one","private","$"),("JSON.MSET","doc:one","$","0","private","$","0"),
                               ("JSON.DEBUG","MEMORY","private")]:
                assert b"no permissions" in local.execute_command("ACL","DRYRUN","json-reader",*invocation)
            assert local.execute_command("OBJECT","ENCODING", key) == b"json"
            assert local.save()
            if args.cli:
                endpoint = [str(args.cli.resolve()), "--addr", f"127.0.0.1:{np}"]
                assert subprocess.check_output(endpoint + ["JSON.SET", "native", "$", "42"]).strip() == b"OK"
                assert subprocess.check_output(endpoint + ["JSON.GET", "native", "$"]).strip() == b"[42]"
            ref.delete(key)
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(local.ping, [child])
            assert json.loads(local.execute_command("JSON.GET", key)) == samples
            assert local.pttl(key) > 0
    print(f"{n} JSON responses matched across RESP2 and RESP3. Cross-restores, snapshot and script checks passed.")


if __name__ == "__main__":
    main()
