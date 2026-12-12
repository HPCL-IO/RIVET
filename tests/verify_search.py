"""Verify search indexes, replica consistency, access rules and native recovery."""

import argparse
import math
import os
import secrets
import struct
import tempfile
from contextlib import ExitStack
from pathlib import Path

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def results(response, content=False):
    if isinstance(response, tuple) and response[0] == "error":
        return response
    if isinstance(response, dict):
        return response[b"total_results"], [
            (r[b"id"], r.get(b"extra_attributes", {})) for r in response[b"results"]
        ]
    if not content:
        return response[0], [(k, {}) for k in response[1:]]
    return response[0], [
        (k, dict(zip(attrs[::2], attrs[1::2])))
        for k, attrs in zip(response[1::2], response[2::2])
    ]


def compare(client, ref, prefix):
    index = prefix + b"idx"
    docs = prefix + b"doc:"
    spec = [
        "ON",
        "HASH",
        "PREFIX",
        1,
        docs,
        "SCHEMA",
        "title",
        "TEXT",
        "price",
        "NUMERIC",
        "SORTABLE",
        "tags",
        "TAG",
        "v",
        "VECTOR",
        "FLAT",
        6,
        "TYPE",
        "FLOAT32",
        "DIM",
        2,
        "DISTANCE_METRIC",
        "L2",
    ]
    count = 0
    with connection(client) as a, connection(ref) as b:

        def same(*args):
            nonlocal count
            x, y = a(*args), b(*args)
            assert x == y, (args, x, y)
            count += 1

        def search(query, *opts, content=False):
            nonlocal count
            args = ["FT.SEARCH", index, query, *opts]
            x, y = results(a(*args), content), results(b(*args), content)
            assert x == y, (args, x, y)
            count += 1

        def ready(endpoint):
            info = endpoint("FT.INFO", index)
            if not isinstance(info, dict):
                info = dict(zip(info[::2], info[1::2], strict=True))
            return int(info[b"indexing"]) == 0 and int(info[b"num_docs"]) == 0

        same("FT.CREATE", index, *spec)
        # Keep initial scans of the shared Redis keyspace separate from
        # insertions. A concurrent scan can affect document frequencies.
        wait_for(lambda: ready(a) and ready(b))
        for i in range(24):
            same(
                "HSET",
                docs + str(i).encode(),
                "title",
                ["red ball", "green ball", "blue bolt", "red bolt"][i % 4],
                "price",
                i,
                "tags",
                ["warm,round", "cool,round", "cool,metal", "warm,metal"][i % 4],
                "v",
                struct.pack("<ff", i, i * i),
            )
        for query in [
            "*",
            "red",
            "ball",
            "bol*",
            "red ball",
            "red|blue",
            "-red",
            "(red|blue) bolt",
            '"red ball"',
            "@title:green",
            "@tags:{round|metal}",
            "@tags:{warm} @price:[2 12]",
            "@price:[(4 12]",
            "@price:[12 4]",
            "@price:[(4 4]",
            "@price:[-inf +inf]",
        ]:
            search(query, "SORTBY", "price", "ASC", "NOCONTENT", "DIALECT", 2)
            search(
                query,
                "SORTBY",
                "price",
                "DESC",
                "LIMIT",
                1,
                3,
                "RETURN",
                2,
                "title",
                "price",
                "DIALECT",
                2,
                content=True,
            )
        for q in (
            "*",
            "-red",
            "@price:[1 3]",
            "@tags:{warm|metal}",
            "@tags:{warm} @price:[1 12]",
            "@title:red",
            "red|blue",
            "red ball",
            '"red ball"',
        ):
            cmd = ("FT.SEARCH", index, q, "NOCONTENT", "WITHSCORES", "LIMIT", 0, 4)

            def scores(data):
                if isinstance(data, dict):
                    return [(v[b"id"], float(v[b"score"])) for v in data[b"results"]]
                return [
                    (k, float(s)) for k, s in zip(data[1::2], data[2::2], strict=True)
                ]

            left, right = scores(a(*cmd)), scores(b(*cmd))
            assert len(left) == len(right) and all(
                k == j and math.isclose(x, y, rel_tol=1e-6, abs_tol=1e-8)
                for (k, x), (j, y) in zip(left, right)
            ), (cmd, left, right)
            count += 1
        for i in (1, 7, 18):
            key = docs + str(i).encode()
            same("HSET", key, "title", "purple ball", "tags", "rare")
            search("@tags:{rare}", "SORTBY", "price", "ASC", "NOCONTENT")
        for i in (2, 8, 17):
            query = "*=>[KNN 3 @v $blob AS dist]"
            search(
                query,
                "PARAMS",
                2,
                "blob",
                struct.pack("<ff", i, i * i),
                "SORTBY",
                "dist",
                "RETURN",
                2,
                "dist",
                "title",
                "DIALECT",
                2,
                content=True,
            )
        same("FT.ALTER", index, "SCHEMA", "ADD", "color", "TAG")
        same("HSET", docs + b"7", "color", "teal")
        search("@color:{teal}", "NOCONTENT")
        same("RENAME", docs + b"7", docs + b"27")
        search("@color:{teal}", "NOCONTENT")
        same("DEL", docs + b"27")
        search("@color:{teal}", "NOCONTENT")
        same("FT.DROPINDEX", index, "DD")
        same("EXISTS", docs + b"3")
        index = prefix + b"json"
        docs = prefix + b"json:"
        same(
            "FT.CREATE",
            index,
            "ON",
            "JSON",
            "PREFIX",
            1,
            docs,
            "SCHEMA",
            "$.title",
            "AS",
            "title",
            "TEXT",
            "$.n",
            "AS",
            "n",
            "NUMERIC",
            "SORTABLE",
            "$.tags[*]",
            "AS",
            "tags",
            "TAG",
        )
        wait_for(lambda: ready(a) and ready(b))
        for i in range(5):
            same(
                "JSON.SET",
                docs + str(i).encode(),
                "$",
                f'{{"title":"green car","n":{i},"tags":["roads","green"]}}',
            )
        search("@tags:{roads} @title:green", "SORTBY", "n", "ASC", "NOCONTENT")
        same("JSON.SET", docs + b"1", "$.title", '"red bicycle"')
        search("@title:bicycle", "NOCONTENT")
        same("FT.DROPINDEX", index, "DD")
    return count


def exercise(server, refport, root):
    used = set()

    def address():
        candidate = port()
        while candidate in used:
            candidate = port()
        used.add(candidate)
        return candidate

    master, follower = address(), address()
    env = dict(
        os.environ,
        RIVET_REDIS_BIND=f"127.0.0.1:{master}",
        RIVET_NATIVE_BIND=f"127.0.0.1:{address()}",
        RIVET_SNAPSHOT=str(root / "state.rvt"),
        RIVET_JOURNAL=str(root / "state.aof"),
    )
    c = redis.Redis(port=master, protocol=2)
    prefix = b"rivet-ft-" + secrets.token_hex(8).encode()
    with ExitStack() as stack:
        proc = stack.enter_context(process(server, [], env, root / "primary.log"))
        wait_for(c.ping, [proc])
        count = 0
        for p in (2, 3):
            count += compare(
                redis.Redis(port=master, protocol=p),
                redis.Redis(port=refport, protocol=p),
                prefix,
            )
        c.execute_command(
            "FT.CREATE", "catalog", "PREFIX", 1, "doc:", "SCHEMA", "title", "TEXT"
        )
        c.hset("doc:a", "title", "plum")
        c.hset("doc:b", "title", "plum")
        c.execute_command(
            "ACL", "SETUSER", "ftuser", "on", ">pw", "~doc:a", "+ft.search"
        )
        with connection(
            redis.Redis(port=master, username="ftuser", password="pw", protocol=2)
        ) as restricted:
            assert results(restricted("FT.SEARCH", "catalog", "plum", "NOCONTENT")) == (
                1,
                [(b"doc:a", {})],
            )
        other = dict(
            env,
            RIVET_REDIS_BIND=f"127.0.0.1:{follower}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{address()}",
            RIVET_SNAPSHOT=str(root / "replica.rvt"),
            RIVET_JOURNAL=str(root / "replica.aof"),
        )
        follower_proc = stack.enter_context(
            process(server, [], other, root / "follower.log")
        )
        r = redis.Redis(port=follower, protocol=2)
        wait_for(r.ping, [follower_proc])
        r.execute_command("FT.CREATE", "former", "SCHEMA", "z", "TEXT")
        r.execute_command("REPLICAOF", "127.0.0.1", master)

        def visible(key, q, n):
            try:
                return r.execute_command("FT.SEARCH", key, q, "NOCONTENT")[0] == n
            except redis.ResponseError:
                return False

        wait_for(lambda: visible("catalog", "plum", 2), [proc, follower_proc])
        assert b"former" not in r.execute_command("FT._LIST")
        c.execute_command("FT.ALTER", "catalog", "SCHEMA", "ADD", "label", "TAG")
        c.hset("doc:b", "label", "blue")
        wait_for(lambda: visible("catalog", "@label:{blue}", 1), [proc, follower_proc])
        c.execute_command(
            "FT.CREATE", "remove", "PREFIX", 1, "hidden:", "SCHEMA", "price", "NUMERIC"
        )
        wait_for(lambda: visible("remove", "*", 0), [proc, follower_proc])
        c.execute_command("FT.DROPINDEX", "remove")
        wait_for(
            lambda: b"remove" not in r.execute_command("FT._LIST"),
            [proc, follower_proc],
        )
        with connection(c) as run:
            assert run("MULTI", "ROLLBACK") == b"OK"
            run("HSET", "doc:a", "title", "apple")
            run("FT.CREATE", "transient", "SCHEMA", "name", "TEXT")
            run("LPUSH", "doc:a", "x")
            assert run("EXEC")[0] == "error"
        assert not c.execute_command("FT.SEARCH", "catalog", "apple", "NOCONTENT")[0]
        assert b"transient" not in c.execute_command("FT._LIST")
        c.save()
        second = redis.Redis(port=master, db=1, protocol=2)
        second.execute_command(
            "FT.CREATE", "catalog", "PREFIX", 1, "other:", "SCHEMA", "tag", "TAG"
        )
        second.hset("other:1", "tag", "separate")
    with process(server, [], env, root / "restart.log") as proc:
        wait_for(c.ping, [proc])
        assert c.execute_command(
            "FT.SEARCH", "catalog", "@label:{blue}", "NOCONTENT"
        ) == [1, b"doc:b"]
        c.flushdb()
        assert c.execute_command("FT._LIST") == []
        assert second.execute_command(
            "FT.SEARCH", "catalog", "@tag:{separate}", "NOCONTENT"
        ) == [1, b"other:1"]
        second.flushall()
        assert second.execute_command("FT._LIST") == []
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--reference-port", required=True, type=int)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        n = exercise(args.server.resolve(), args.reference_port, Path(temp))
    print(
        f"{n} Redis search replies matched; ACL, rollback, replica and restart checks passed."
    )


if __name__ == "__main__":
    main()
