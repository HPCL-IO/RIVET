"""Check command discovery, argument descriptions, routing keys and alias permissions."""

import argparse
import os
from pathlib import Path
import tempfile

import redis

from verify_network import port, process, wait_for_port


def mapping(value):
    return value if isinstance(value, dict) else dict(zip(value[::2], value[1::2]))


def check(connection, rivet):
    def call(*args):
        connection.send_command(*args)
        return connection.read_response()

    def error(*args):
        try:
            call(*args)
        except redis.ResponseError as exc:
            return str(exc)
        raise AssertionError(f"command unexpectedly succeeded: {args}")

    names = {n.lower() for n in call("COMMAND", "LIST")}
    assert {"get", "set", "slaveof", "replicaof", "command|docs", "memory|usage"} <= names
    assert "rvextension" not in names
    infos = call("COMMAND")
    roots = {r[0].lower(): r for r in infos}
    assert len(roots) == call("COMMAND", "COUNT")
    assert set(roots) == {n for n in names if "|" not in n}
    for root, row in roots.items():
        children = {c[0].lower() for c in row[9]}
        assert children == {n for n in names if n.startswith(root + "|")}, root
        assert row[1] != 0 and (row[3:6] == [0, 0, 0] or row[3] > 0), root
    chosen = ["get", "config", "config|get", "xgroup|create", "slaveof", "bogus|child"]
    rows = call("COMMAND", "INFO", *chosen)
    assert [r[0].lower() if r else None for r in rows] == chosen[:-1] + [None]
    assert rows[0][1] == 2 and rows[0][3:6] == [1, 1, 1]
    assert {r[0] for r in rows[1][9]} >= {"config|get", "config|set", "config|help"}
    get_spec = mapping(rows[0][8][0])
    assert set(get_spec["flags"]) == {"RO", "access"}
    assert mapping(mapping(get_spec["begin_search"])["spec"])["index"] == 1
    assert set(call("COMMAND", "LIST", "FILTERBY", "PATTERN", "config|?et")) == {"config|get", "config|set"}
    assert set(call("COMMAND", "LIST", "FILTERBY", "ACLCAT", "set")) >= {"sadd", "scard"}
    assert call("COMMAND", "LIST", "FILTERBY", "MODULE", "nonexistent") == []
    docs = mapping(call("COMMAND", "DOCS", *chosen))
    assert set(docs) == set(chosen[:-1])
    assert mapping(docs["get"])["group"] == "string"
    assert mapping(mapping(docs["get"])["arguments"][0])["type"] == "key"
    assert "config|set" in mapping(mapping(docs["config"])["subcommands"])
    assert call("COMMAND", "GETKEYS", "ZUNIONSTORE", "dest", 2, "k1", "k2") == ["dest", "k1", "k2"]
    assert call("COMMAND", "GETKEYS", "EVAL", "return 0", 0) == []
    assert call("COMMAND", "GETKEYS", "MIGRATE", "host", 1234, "", 0, 4000, "KEYS", "a", "b") == ["a", "b"]
    assert call("COMMAND", "GETKEYS", "PFDEBUG", "ENCODING", "hll") == ["hll"]
    assert "no key arguments" in error("COMMAND", "GETKEYS", "PING")
    assert "Invalid number of arguments" in error("COMMAND", "GETKEYS", "GET")
    # Redis 8.10 accepts a destination without sources here. Rivet targets
    # the 8.0 dialect. Both versions must agree when a source is supplied.
    assert call("COMMAND", "GETKEYS", "PFMERGE", "dest", "source") == ["dest", "source"]
    version = next(line.removeprefix("redis_version:") for line in call("INFO", "SERVER").splitlines()
                   if line.startswith("redis_version:"))
    if not rivet and tuple(map(int, version.split(".")[:2])) >= (8, 10):
        assert call("COMMAND", "GETKEYS", "PFMERGE", "dest") == ["dest"]
        print("Redis", version, "accepts PFMERGE with just the destination in GETKEYS")
    else:
        assert "Invalid arguments" in error("COMMAND", "GETKEYS", "PFMERGE", "dest")
    assert "Invalid command" in error("COMMAND", "GETKEYS", "not-a-command", "key")
    for command, expected in [
        (["BITFIELD", "b", "GET", "u4", 0], [{"RO", "access"}]),
        (["BITFIELD", "b", "INCRBY", "u4", 0, 1], [{"RW", "access", "update"}]),
        (["SET", "a", "b", "GET"], [{"RW", "access", "update"}]),
        (["MOVE", "a", 1], [{"RW", "access", "update"}]),
    ]:
        assert [set(flags) for _, flags in call("COMMAND", "GETKEYSANDFLAGS", *command)] == expected
    if rivet:
        args = ("ACL", "DRYRUN", "catalog-user")
        assert call("ACL", "SETUSER", "catalog-user", "reset", "on", "~*", "+slaveof") == "OK"
        assert call(*args, "REPLICAOF", "NO", "ONE") == "OK"
        assert call("ACL", "SETUSER", "catalog-user", "-replicaof") == "OK"
        assert "permission" in call(*args, "SLAVEOF", "NO", "ONE").lower()
    connection.disconnect()
    return len(roots), len(names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--disposable-redis-port", type=int)
    args = parser.parse_args()
    resp, native = port(), port()
    while native == resp:
        native = port()
    with tempfile.TemporaryDirectory() as directory:
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{resp}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
        with process(args.server.resolve(), [], env, Path(directory) / "server.log") as proc:
            wait_for_port(resp, [proc])
            print("Rivet roots and total names", check(redis.Connection(port=resp, decode_responses=True), True))
    if args.disposable_redis_port:
        print("Redis roots and total names", check(redis.Connection(port=args.disposable_redis_port, decode_responses=True), False))


if __name__ == "__main__":
    main()
