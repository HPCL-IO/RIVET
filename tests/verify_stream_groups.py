"""Check consumer group progress, bounded PEL scans and mixed blocking waiters."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import sys

import redis

from verify_network import port, process, wait_for
from verify_sorted import connection

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "python"))
from rivet import Client


def pending(r, key):
    for i in range(1, 26):
        r.xadd(key, {b"field": bytes([i])}, id=f"{i}-0")
    r.xgroup_create(key, "g", "0")
    with connection(r) as cmd:
        cmd("XREADGROUP", "GROUP", "g", "a", "STREAMS", key, ">")
        assert cmd("XCLAIM", key, "g", "a", 0, "21-0", "TIME", 1, "JUSTID") == [b"21-0"]
        assert cmd("XAUTOCLAIM", key, "g", "b", 999999, "0", "COUNT", 1, "JUSTID") == [b"11-0", [], []]
        assert cmd("XAUTOCLAIM", key, "g", "b", 999999, "11", "COUNT", 1, "JUSTID") == [b"21-0", [], []]
        assert cmd("XAUTOCLAIM", key, "g", "b", 999999, "21", "COUNT", 1, "JUSTID") == [b"22-0", [b"21-0"], []]
        assert r.xdel(key, "22-0", "23-0") == 2
        assert cmd("XAUTOCLAIM", key, "g", "b", 0, "(21-0", "COUNT", 2) == [b"24-0", [], [b"22-0", b"23-0"]]
        assert cmd("XPENDING", key, "g")[0] == 23
    for count in (0, -1, (1 << 63) - 1):
        try:
            r.execute_command("XAUTOCLAIM", key + b":missing", "g", "a", 0, 0, "COUNT", count)
        except redis.ResponseError as error:
            assert "COUNT" in str(error), error
        else:
            raise AssertionError(f"accepted invalid COUNT {count}")


def state(r, key):
    groups = r.xinfo_groups(key)
    assert len(groups) == 1
    return groups[0]["entries-read"], groups[0]["lag"]


def progress(r, key):
    r.xgroup_create(key, "g", "0", mkstream=True)
    assert state(r, key) == (None, 0)
    for seq in range(1, 5):
        r.xadd(key, {"i": seq}, id=f"{seq}-0")
    r.xreadgroup("g", "a", {key: ">"}, count=1)
    assert state(r, key) == (1, 3)
    r.xdel(key, "3-0")
    assert state(r, key) == (1, None)
    r.xreadgroup("g", "a", {key: ">"}, count=1)
    assert state(r, key) == (None, None)
    r.xtrim(key, minid="4-0", approximate=False)
    assert state(r, key) == (None, 1)
    r.xreadgroup("g", "a", {key: ">"})
    assert state(r, key) == (4, 0)
    r.xgroup_setid(key, "g", "999-0")
    assert state(r, key) == (None, None)


def blocked(r, key):
    r.xgroup_create(key, "g", "0", mkstream=True)
    with ThreadPoolExecutor(max_workers=2) as workers:
        grouped = workers.submit(r.xreadgroup, "g", "a", {key: ">"}, block=3500)
        plain = workers.submit(r.xread, {key: "$"}, block=3500)
        wait_for(lambda: r.info("clients")["blocked_clients"] == 2, seconds=2)
        info = r.info("clients")
        assert (info["total_blocking_keys"], info["total_blocking_keys_on_nokey"]) == (1, 1)
        assert r.xgroup_destroy(key, "g")
        try:
            grouped.result(2)
        except redis.ResponseError as error:
            assert "NOGROUP" in str(error).upper() or "group" in str(error).lower(), error
        else:
            raise AssertionError("group waiter survived group deletion")
        info = r.info("clients")
        assert (info["total_blocking_keys"], info["total_blocking_keys_on_nokey"]) == (1, 0)
        r.xadd(key, {"a": "b"}, id="1-0")
        assert plain.result(2) == [[key, [(b"1-0", {b"a": b"b"})]]]
        assert r.info("clients")["total_blocking_keys"] == 0


def info_stats(r):
    with connection(r) as cmd:
        cmd("CONFIG", "RESETSTAT")
        assert cmd("MULTI") == b"OK"
        assert cmd("GET", "unused") == b"QUEUED"
        assert cmd("DISCARD") == b"OK"
        assert "cmdstat_get" not in r.info("commandstats")
        cmd("SET", "sample", b"")
        cmd("MULTI")
        cmd("GET", "sample")
        cmd("HGET", "sample", "field")
        assert isinstance(cmd("EXEC")[1], redis.ResponseError)
        cmd("MULTI")
        assert cmd("GET") == ("error", "ERR")
        assert cmd("EXEC") == ("error", "ERR")
    stats = r.info("commandstats")
    assert stats["cmdstat_get"]["calls"] == 1
    assert stats["cmdstat_get"]["rejected_calls"] == 1
    assert stats["cmdstat_hget"]["failed_calls"] == 1
    errors = r.info("errorstats")
    assert {k: v["count"] for k,v in errors.items()} == {
        "errorstat_ERR": 1, "errorstat_EXECABORT": 1, "errorstat_WRONGTYPE": 1}, errors
    assert r.info("stats")["total_error_replies"] == 3
    assert "used_cpu_user" in r.info("CPU")
    with connection(r) as cmd:
        cmd("SELECT", 7)
        cmd("SET", "size", b"")
        assert b"db7_distrib_strings_sizes:0=1\r\n" in cmd("INFO", "KEYSIZES")
        for n in [1, 1023, 1024, 2048, 0]:
            cmd("SET", "size", b"z" * n)
        cmd("DEL", "size")
        cmd("SADD", "size", "x", "y", "z")
        assert b"db7_distrib_sets_items:2=1\r\n" in cmd("INFO", "KEYSIZES")
        cmd("DEL", "size")
        assert b"db7_distrib" not in cmd("INFO", "KEYSIZES")
        cmd("SELECT", 0)


def verify(binary, root):
    rp, np = port(), port()
    while np == rp:
        np = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_SNAPSHOT=str(root / "state.rvt"))
    key = b"pending:\x00\xff"
    with process(binary, [], env, root / "serve.log") as server, redis.Redis(port=rp, protocol=2) as r:
        wait_for(r.ping, [server])
        pending(r, key)
        progress(r, b"progress")
        blocked(r, b"block")
        info_stats(r)
        with Client.connect(port=np) as c:
            assert c.call("XPENDING", key, b"g")[0] == 23
            assert c.call("XACK", key, b"g", b"21-0") == 1
        assert r.xpending(key, "g")["pending"] == 22
        assert r.save()
    with process(binary, [], env, root / "restart.log") as server, redis.Redis(port=rp, protocol=3) as r:
        wait_for(r.ping, [server])
        assert r.xpending(key, "g")["pending"] == 22
        assert state(r, b"progress") == (None, None)
    print("Stream group cursors, lag, deleted entries, bounded PEL traversal, blocked keys, "
          "transaction error counts, key size histograms, RVT/1 acknowledgements and snapshot recovery passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        verify(args.server.resolve(), Path(directory))
