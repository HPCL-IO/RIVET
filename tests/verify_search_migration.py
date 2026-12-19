"""Verify search definitions and documents with a disposable stock Redis container."""

import argparse
import os
import re
import secrets
import struct
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

import redis
from verify_network import companion, port, process, wait_for


def pairs(value):
    if isinstance(value, dict):
        return value
    return dict(zip(value[::2], value[1::2], strict=True))


def definition(db, name):
    metadata = pairs(db.execute_command("FT.INFO", name))
    rule = pairs(metadata[b"index_definition"])
    if (
        metadata[b"index_options"]
        or set(rule) - {b"key_type", b"prefixes", b"default_score", b"indexes_all"}
        or float(rule[b"default_score"]) != 1
        or rule.get(b"indexes_all", b"false") != b"false"
    ):
        raise ValueError(f"unsupported search index options on {name!r}")
    prefixes = rule[b"prefixes"]
    args = [b"ON", rule[b"key_type"], b"PREFIX", len(prefixes), *sorted(prefixes)]
    if b"stopwords_list" in metadata:
        stops = sorted(metadata[b"stopwords_list"])
        args.extend([b"STOPWORDS", len(stops), *stops])
    args.append(b"SCHEMA")
    for attribute in metadata[b"attributes"]:
        if isinstance(attribute, dict):
            data = dict(attribute)
            flags = set(data.pop(b"flags", []))
        else:
            data = {}
            flags = set()
            it = iter(attribute)
            for word in it:
                if word in (
                    b"identifier",
                    b"attribute",
                    b"type",
                    b"WEIGHT",
                    b"SEPARATOR",
                    b"algorithm",
                    b"data_type",
                    b"dim",
                    b"distance_metric",
                ):
                    data[word] = next(it)
                else:
                    flags.add(word)
        if flags - {b"NOSTEM", b"SORTABLE", b"UNF", b"CASESENSITIVE", b"NOINDEX"}:
            raise ValueError(f"unsupported search field flags on {name!r}")
        args.append(data[b"identifier"])
        if data[b"attribute"] != data[b"identifier"]:
            args.extend([b"AS", data[b"attribute"]])
        kind = data[b"type"]
        args.append(kind)
        if kind == b"TEXT":
            if b"NOSTEM" in flags:
                args.append(b"NOSTEM")
            args.extend([b"WEIGHT", float(data[b"WEIGHT"])])
        elif kind == b"TAG":
            if data[b"SEPARATOR"]:
                args.extend([b"SEPARATOR", data[b"SEPARATOR"]])
            if b"CASESENSITIVE" in flags:
                args.append(b"CASESENSITIVE")
        elif kind == b"VECTOR" and data[b"algorithm"] == b"FLAT":
            args.extend(
                [
                    b"FLAT",
                    6,
                    b"TYPE",
                    data[b"data_type"],
                    b"DIM",
                    int(data[b"dim"]),
                    b"DISTANCE_METRIC",
                    data[b"distance_metric"],
                ]
            )
        elif kind != b"NUMERIC":
            raise ValueError(f"unsupported search field type on {name!r}")
        if b"SORTABLE" in flags:
            args.append(b"SORTABLE")
            if b"UNF" in flags and rule[b"key_type"] == b"HASH" and kind == b"TEXT":
                args.append(b"UNF")
        if b"NOINDEX" in flags:
            args.append(b"NOINDEX")
    return args


def url(client):
    options = client.connection_pool.connection_kwargs
    host = options.get("host", "localhost")
    return f"redis://{'127.0.0.1' if host == 'localhost' else host}:{options.get('port', 6379)}"


def copy(migrate, source, target):
    env = dict(os.environ, RIVET_SOURCE_URL=url(source), RIVET_TARGET_URL=url(target))
    db = source.connection_pool.connection_kwargs.get("db", 0)
    result = subprocess.run([str(migrate), "--db", str(db)], env=env, capture_output=True, text=True)
    if result.returncode:
        raise ValueError(result.stderr.strip() or f"rivet-migrate exited with {result.returncode}")
    copied = re.fullmatch(r"Copied (\d+) keys\. Both directions verified\.\s*", result.stdout)
    assert copied, result.stdout
    return int(copied.group(1))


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
    migrate = companion(server, "rivet-migrate")
    with stock(image) as (source, container):
        seed(source)
        schemas = {
            name: definition(source, name)
            for name in source.execute_command("FT._LIST")
        }
        with rivet(server, directory, directory / "empty.rvt") as target:
            assert copy(migrate, source, target) == 5
            assert copy(migrate, source, target) == 0
            verify(target, schemas)
            source.flushall()
            assert copy(migrate, target, source) == 5
            assert copy(migrate, target, source) == 0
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
