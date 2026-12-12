"""Verify search definitions and documents with a disposable stock Redis container."""

import argparse
import os
import secrets
import struct
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

import redis
from verify_network import port, process, wait_for

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from migrate import copy
from search_migration import definition


@contextmanager
def stock(image, rdb=None):
    name = "rivet-search-check-" + secrets.token_hex(8)
    endpoint = port()

    def podman(*args):
        subprocess.run(["podman", *args], check=True, stdout=subprocess.DEVNULL)

    podman(
        "create",
        "--pull=never",
        "--name",
        name,
        "-p",
        f"127.0.0.1:{endpoint}:6379",
        image,
        "redis-server",
        "--save",
        "",
    )
    try:
        if rdb:
            podman("cp", str(rdb), name + ":/data/dump.rdb")
        podman("start", name)
        client = redis.Redis(port=endpoint, protocol=2)
        wait_for(client.ping)
        yield client, name
    finally:
        podman("rm", "-f", "--volumes", name)


@contextmanager
def rivet(server, directory, snapshot):
    endpoint = port()
    native = port()
    while endpoint == native:
        native = port()
    env = dict(
        os.environ,
        RIVET_REDIS_BIND=f"127.0.0.1:{endpoint}",
        RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
        RIVET_SNAPSHOT=str(snapshot),
    )
    with process(server, [], env, directory / "rivet.log") as proc:
        client = redis.Redis(port=endpoint, protocol=2)
        wait_for(client.ping, [proc])
        yield client


def seed(c):
    c.execute_command(
        "FT.CREATE",
        "items",
        "ON",
        "HASH",
        "PREFIX",
        1,
        "item:",
        "SCHEMA",
        "name",
        "TEXT",
        "NOSTEM",
        "WEIGHT",
        2,
        "SORTABLE",
        "UNF",
        "price",
        "NUMERIC",
        "SORTABLE",
        "tag",
        "TAG",
        "SEPARATOR",
        ";",
        "CASESENSITIVE",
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
    )
    c.execute_command(
        "FT.CREATE",
        "posts",
        "ON",
        "JSON",
        "PREFIX",
        1,
        "post:",
        "STOPWORDS",
        2,
        "the",
        "into",
        "SCHEMA",
        "$.title",
        "AS",
        "title",
        "TEXT",
        "$.tags[*]",
        "AS",
        "tag",
        "TAG",
    )
    for i in range(4):
        c.hset(
            f"item:{i}",
            mapping={
                "name": "Fast bike",
                "price": i,
                "tag": "White;Grey",
                "v": struct.pack("<ff", i, i),
            },
        )
    c.execute_command(
        "JSON.SET",
        "post:1",
        "$",
        '{"title":"The vintage bicycle","tags":["Red","sale"]}',
    )


def verify(c, schemas):
    wait_for(
        lambda: c.execute_command("FT.SEARCH", "items", "*", "LIMIT", 0, 0)[0] == 4
    )
    wait_for(
        lambda: c.execute_command("FT.SEARCH", "posts", "*", "LIMIT", 0, 0)[0] == 1
    )
    assert set(c.execute_command("FT._LIST")) == set(schemas)
    for name, expected in schemas.items():
        assert definition(c, name) == expected, (name, definition(c, name), expected)
    assert c.execute_command(
        "FT.SEARCH",
        "items",
        "@name:fast @tag:{White} @price:[1 3]",
        "SORTBY",
        "price",
        "DESC",
        "NOCONTENT",
    ) == [3, b"item:3", b"item:2", b"item:1"]
    assert c.execute_command(
        "FT.SEARCH",
        "items",
        "*=>[KNN 1 @v $blob AS d]",
        "PARAMS",
        2,
        "blob",
        struct.pack("<ff", 2, 2),
        "NOCONTENT",
        "DIALECT",
        2,
    ) == [1, b"item:2"]
    assert c.execute_command(
        "FT.SEARCH", "posts", "@tag:{red} @title:bicycle", "NOCONTENT"
    ) == [1, b"post:1"]


def exercise(server, image, directory):
    with stock(image) as (source, container):
        seed(source)
        schemas = {
            name: definition(source, name)
            for name in source.execute_command("FT._LIST")
        }
        with rivet(server, directory, directory / "empty.rvt") as target:
            assert copy(source, target, include_indexes=True) == 5
            assert copy(source, target, include_indexes=True) == 0
            verify(target, schemas)
            source.flushall()
            assert copy(target, source, include_indexes=True) == 5
            assert copy(target, source, include_indexes=True) == 0
            verify(source, schemas)
        source.save()
        raw = directory / "source.rdb"
        subprocess.run(
            ["podman", "cp", container + ":/data/dump.rdb", str(raw)], check=True
        )
    native = directory / "sort.rvt"
    exported = directory / "export.rdb"
    subprocess.run([server, "--import-rdb", raw, native], check=True)
    with rivet(server, directory, native) as restored:
        verify(restored, schemas)
    subprocess.run([server, "--export-rdb", native, exported], check=True)
    with stock(image, exported) as (restored, _):
        wait_for(
            lambda: (
                restored.execute_command("FT.SEARCH", "items", "*", "LIMIT", 0, 0)[0]
                == 4
            )
        )
        verify(restored, schemas)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        exercise(args.server.resolve(), args.image, Path(directory))
    print(
        "Verified search metadata, documents and queries after bidirectional live and RDB transfers."
    )
