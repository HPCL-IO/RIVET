"""Compare time series, compaction and label queries with a Redis reference."""
import argparse
import math
import random
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile

import redis
from verify_network import companion, port, process, wait_for
from verify_sorted import connection


class SeriesDatabase:
    def __init__(self, client, key):
        self.client=client
        self.key=key

    def scan_iter(self):
        return self.client.scan_iter(match=self.key)

    def __getattr__(self, attr):
        return getattr(self.client, attr)


def migrate_binary():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--server", type=Path, required=True)
    return companion(parser.parse_known_args()[0].server, "rivet-migrate")


def endpoint(client):
    options = client.connection_pool.connection_kwargs
    host = options.get("host", "localhost")
    return "127.0.0.1" if host == "localhost" else host, options.get("port", 6379)


def database(client):
    return client.connection_pool.connection_kwargs.get("db", 0)


def copy(source, target):
    key = source.key
    assert target.key == key and endpoint(source) != endpoint(target)
    used = {database(source), database(target)}
    scratch = next((db for db in range(15, 0, -1) if db not in used and not any(
        redis.Redis(host=host, port=number, db=db, protocol=2).dbsize()
        for host, number in (endpoint(source), endpoint(target)))), None)
    assert scratch is not None, "no logical database is empty on both servers"
    staged = [(wrapper, redis.Redis(host=endpoint(wrapper)[0], port=endpoint(wrapper)[1], db=scratch, protocol=2))
              for wrapper in (source, target)]
    try:
        for wrapper, _ in staged:
            wrapper.client.move(key, scratch)
        env = dict(os.environ, RIVET_SOURCE_URL="redis://%s:%d" % endpoint(source),
                   RIVET_TARGET_URL="redis://%s:%d" % endpoint(target))
        result = subprocess.run([str(migrate_binary()), "--db", str(scratch), "--skip-search-indexes"],
                                env=env, capture_output=True, text=True)
        if result.returncode:
            raise ValueError(result.stderr.strip() or f"rivet-migrate exited with {result.returncode}")
        copied = re.fullmatch(r"Copied (\d+) keys\. Both directions verified\.\s*", result.stdout)
        assert copied, result.stdout
        return int(copied.group(1))
    finally:
        for wrapper, holder in staged:
            if holder.exists(key):
                assert holder.move(key, database(wrapper)), f"could not restore {key!r} from database {scratch}"


def comparable(item):
    if isinstance(item, dict):
        return {k: comparable(v) for k, v in item.items()}
    if isinstance(item, list):
        return [comparable(v) for v in item]
    if isinstance(item, redis.ResponseError):
        return ("error",)
    if isinstance(item, bytes):
        try:
            return comparable(float(item))
        except ValueError:
            return item
    if isinstance(item, float):
        return "nan" if math.isnan(item) else round(item, 10)
    return item


def compare(actual, oracle, prefix, newest, latest):
    a, b, d, x = (prefix + suffix for suffix in (b":a", b":b", b":d", b":x"))
    count = 0

    def check(*args):
        nonlocal count
        expected = comparable(oracle(*args))
        value = comparable(actual(*args))
        if args[0] == "TS.INFO":
            def metadata(info):
                if isinstance(info, list):
                    info = dict(zip(info[::2], info[1::2], strict=True))
                return {k: v for k, v in info.items() if k != b"memoryUsage"}
            value, expected = metadata(value), metadata(expected)
        assert value == expected, (args, value, expected)
        count += 1

    check("DEL", a, b, d, x)
    for key, loc in [(a, b"east"), (b, b"west")]:
        check("TS.CREATE", key, "DUPLICATE_POLICY", "LAST", "LABELS", "run", prefix, "site", loc)
    check("TS.CREATE", d)
    check("TS.CREATERULE", a, d, "AGGREGATION", "SUM", 10)
    check("TS.CREATERULE", a, d, "AGGREGATION", "SUM", 10)
    check("TS.INFO", a)
    for t, v in [(1, 1), (2, 2), (3, 3), (10, 8), (22, -4), (24, -2), (50, 4)]:
        check("TS.MADD", a, t, v, b, t, v*2)
        check("TS.GET", d)
        if latest:
            check("TS.GET", d, "LATEST")
    check("TS.ADD", a, 1, 8)
    for agg in ["sum", "min", "max", "avg", "first", "last", "range", "count", "std.p", "std.s", "var.p", "var.s"]:
        for cmd in ["TS.RANGE", "TS.REVRANGE"]:
            for opts in [[], ["COUNT", 2], ["BUCKETTIMESTAMP", "mid"], ["BUCKETTIMESTAMP", "+", "EMPTY"]]:
                if not newest and cmd=="TS.REVRANGE" and agg in ["first","last"]:
                    expected=oracle(cmd,a,"-","+","AGGREGATION","last" if agg=="first" else "first",10,*opts)
                    if "EMPTY" not in opts:
                        assert comparable(actual(cmd,a,"-","+","AGGREGATION",agg,10,*opts))==comparable(expected)
                        count+=1
                else:
                    check(cmd, a, "-", "+", "AGGREGATION", agg, 10, *opts)
    check("TS.RANGE", a, "-", "+", "FILTER_BY_VALUE", 0, 5)
    check("TS.RANGE", a, "-", "+", "FILTER_BY_TS", 1, 22, 200, "COUNT", 1)
    check("TS.RANGE", a, 1, 30, "ALIGN", "start", "AGGREGATION", "sum", 10)
    check("TS.RANGE", a, "-", "+", "COUNT", 0)
    filters = [b"run="+prefix]
    for extra in [[], ["site=east"], ["site!=(east)"], ["site=(east,west)"], ["other="], ["site!="]]:
        check("TS.QUERYINDEX", *filters, *extra)
        for labels in [[], ["WITHLABELS"], ["SELECTED_LABELS", "site", "missing"]]:
            check("TS.MGET", *labels, "FILTER", *filters, *extra)
            for cmd in ["TS.MRANGE", "TS.MREVRANGE"]:
                check(cmd, "-", "+", *labels, "FILTER", *filters, *extra)
                check(cmd, "-", "+", *labels, "AGGREGATION", "sum", 10, "FILTER", *filters, *extra)
                check(cmd, "-", "+", *labels, "FILTER", *filters, *extra, "GROUPBY", "run", "REDUCE", "sum")
    check("TS.QUERYINDEX", "site!=")
    check("TS.ALTER", b, "LABELS", "run", prefix, "site", "east")
    check("TS.QUERYINDEX", *filters, "site=east")
    check("TS.INCRBY", a, 1, "TIMESTAMP", 51)
    check("TS.DECRBY", a, 3, "TIMESTAMP", 51)
    check("TS.INCRBY", a, 1, "TIMESTAMP", 20)
    check("TS.DEL", a, 21, 22)
    if latest:
        check("TS.RANGE", d, "-", "+")
    else:
        assert comparable(actual("TS.RANGE", d, "-", "+"))==[[0,13.0],[10,8.0],[20,-2.0]]
    check("COPY", a, x)
    check("TS.INFO", x)
    check("RENAME", a, x)
    if latest:
        check("TS.INFO", d)
        check("TS.DELETERULE", x, d)
    else:
        info=actual("TS.INFO",d)
        if isinstance(info,list):
            info=dict(zip(info[::2],info[1::2],strict=True))
        assert info[b"sourceKey"]==x
        assert actual("TS.DELETERULE",x,d)==b"OK"
        oracle("TS.DELETERULE",x,d)
    check("TS.INFO", d)
    check("TS.MADD", d, 501, 4, d, 501, 5, a, 501, 7)
    check("TS.CREATE", a, "RETENTION", 10, "DUPLICATE_POLICY", "LAST", "IGNORE", 2, 1)
    for stamp, val in [(10,5),(11,5),(12,6),(14,5),(30,5),(19,3),(21,4)]:
        check("TS.ADD", a, stamp, val)
    check("TS.RANGE", a, "-", "+")
    for policy in ["BLOCK","LAST","FIRST","MIN","MAX","SUM"]:
        check("TS.ADD", a, 21, 6, "ON_DUPLICATE", policy)
        check("TS.RANGE", a, 21, 21)
    if newest:
        check("TS.ADD", b, 100, "NaN")
        for agg in ["countall","countnan","avg"]:
            check("TS.RANGE", b, "-", "+", "AGGREGATION", agg, 10)
    check("DEL", a, b, d, x)
    return count


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    p.add_argument("--reference-port", required=True, type=int)
    p.add_argument("--reference-db", type=int, default=0)
    p.add_argument("--cli", type=Path)
    args = p.parse_args()
    prefix = b"ts-rivet-" + secrets.token_hex(8).encode()
    n = 0
    with tempfile.TemporaryDirectory() as tmp:
        rp, np = port(), port()
        while rp == np:
            np = port()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_SNAPSHOT=str(Path(tmp) / "db.rvt"))
        local = redis.Redis(port=rp, protocol=2)
        with process(args.server.resolve(), [], env, Path(tmp) / "first.log") as child:
            wait_for(local.ping, [child])
            for proto in [2,3]:
                ref = redis.Redis(port=args.reference_port, db=args.reference_db, protocol=proto)
                with connection(redis.Redis(port=rp, protocol=proto)) as r, connection(ref) as f:
                    newest = tuple(map(int, ref.info("server")["redis_version"].split(".")[:2])) >= (8,10)
                    n += compare(r, f, prefix, newest, args.reference_db == 0)
            with connection(local) as r:
                assert r("TS.CREATE", "sensor", "LABELS", "site", "east") == b"OK"
                assert r("TS.CREATE", "hourly") == b"OK"
                assert r("TS.CREATERULE","sensor","hourly","AGGREGATION","avg",10) == b"OK"
                assert r("TS.ADD","sensor",1,5) == 1
                assert r("TS.GET","hourly","LATEST") == [0,b"5"]
                assert r("TS.ADD","sensor",11,7) == 11
                assert r("TS.GET","hourly") == [0,b"5"]
                assert r("SAVE") == b"OK"
                assert r("ACL","SETUSER","tsreader","on","nopass","+@timeseries","~sensor*") == b"OK"
                assert r("ACL","DRYRUN","tsreader","TS.GET","sensor") == b"OK"
                assert b"no permissions" in r("ACL","DRYRUN","tsreader","TS.CREATERULE","sensor","other","AGGREGATION","sum",10)
                assert b"no permissions" in r("ACL","DRYRUN","tsreader","TS.QUERYINDEX","site=east")
            rng=random.Random(12)
            for encoding in ["compressed","uncompressed"]:
                ref.delete(prefix)
                ref.execute_command("TS.CREATE",prefix,"ENCODING",encoding,"CHUNK_SIZE",96,"RETENTION",9000,
                                    "DUPLICATE_POLICY","sum","LABELS","kind","cross")
                stamp=2**38
                expected=[]
                for i in range(160):
                    stamp+=rng.choice([1,2,8,19,100])
                    val=rng.choice([rng.random()*100,-3.0,0.5,0.5,2**50+0.5])
                    ref.execute_command("TS.ADD",prefix,stamp,val)
                    expected.append((stamp,val))
                assert local.restore(prefix,60000,ref.dump(prefix),replace=True)
                with connection(local) as r:
                    assert [(t,float(v)) for t,v in r("TS.RANGE",prefix,"-","+")]==expected
                assert ref.restore(prefix,0,local.dump(prefix),replace=True)
                with connection(ref) as r:
                    assert [(t,float(v)) for t,v in r("TS.RANGE",prefix,"-","+")]==expected
                    assert r("TS.ADD",prefix,stamp+1,3)==stamp+1
                local.delete(prefix)
                src=SeriesDatabase(redis.Redis(port=args.reference_port,db=args.reference_db,protocol=2),prefix)
                dst=SeriesDatabase(local,prefix)
                assert copy(src,dst)==1 and copy(src,dst)==0
                ref.delete(prefix)
                assert copy(dst,src)==1
                ref.delete(prefix)
            if args.cli:
                endpoint = [str(args.cli.resolve()), "--addr", f"127.0.0.1:{np}"]
                assert subprocess.check_output(endpoint + ["TS.ADD","native","12","9"]).strip() == b"12"
        with process(args.server.resolve(), [], env, Path(tmp) / "restart.log") as child:
            wait_for(local.ping, [child])
            with connection(local) as r:
                assert r("TS.QUERYINDEX","site=east") == [b"sensor"]
                assert r("TS.GET","hourly","LATEST") == [10,b"7"]
                assert r("TS.ADD","sensor",21,11) == 21
                assert r("TS.GET","hourly") == [10,b"7"]
                assert r("EVAL_RO","return redis.call('TS.GET', KEYS[1])",1,"sensor") == [21,b"11"]
    print(f"{n} time-series replies matched. Compaction, snapshot and access-control checks passed.")


if __name__ == "__main__":
    main()
