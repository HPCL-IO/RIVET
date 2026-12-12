"""Verify immediate key removal and background reclamation through the RESP endpoint."""

import argparse
import os
from pathlib import Path
import tempfile

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection


def verify(server, directory):
    primary, native = port(), port()
    while native == primary:
        native = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{primary}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_CONFIG=str(directory / "settings"), RIVET_SNAPSHOT=str(directory / "state.rvt"))
    client = redis.Redis(port=primary, protocol=2)
    other = redis.Redis(port=primary, db=1, protocol=2)
    values = [f"member-{i}".encode() for i in range(128)]

    def count():
        return client.info("memory")["lazyfreed_objects"]

    with process(server, [], env, directory / "server.log") as child:
        wait_for(client.ping, [child])
        client.config_set("set-max-listpack-entries", 0)
        assert client.config_get("lazyfree-lazy-server-del") == {"lazyfree-lazy-server-del": "no"}
        client.sadd("sync", *values)
        client.delete("sync")
        assert count() == 0
        client.sadd("async", *values)
        assert client.unlink("async") == 1 and not client.exists("async")
        wait_for(lambda: count() >= 1, [child])
        client.sadd("rollback", *values)
        with connection(client) as cmd:
            assert cmd("MULTI", "ROLLBACK") == b"OK"
            assert cmd("UNLINK", "rollback") == b"QUEUED"
            assert cmd("HGET", "string", "field") == b"QUEUED"
            assert cmd("SET", "wrong", "type") == b"QUEUED"
            assert cmd("LPUSH", "wrong", "type") == b"QUEUED"
            assert cmd("EXEC")[0] == "error"
        assert client.smembers("rollback") == set(values)
        client.config_set("lazyfree-lazy-server-del", "yes")
        client.sadd("overwrite", *values)
        before = count()
        assert client.sadd("overwrite", b"one-more-member") == 1
        memory = client.info("memory")
        assert memory["lazyfreed_objects"] + memory["lazyfree_pending_objects"] == before
        assert client.set("overwrite", b"new")
        wait_for(lambda: count() > before, [child])
        assert client.get("overwrite") == b"new"
        client.sadd("pop", *values)
        before = count()
        assert set(client.spop("pop", len(values))) == set(values)
        wait_for(lambda: count() > before, [child])
        assert not client.exists("pop")
        for i in range(150):
            client.set(str(i), str(i))
        other.set("preserved", b"one")
        before = count()
        keys = client.dbsize()
        assert client.flushdb(asynchronous=True)
        assert client.dbsize() == 0
        assert other.get("preserved") == b"one"
        wait_for(lambda: count() >= before + keys, [child])
        assert client.flushall(asynchronous=True)
        assert not other.exists("preserved")
        wait_for(lambda: client.info("memory")["lazyfree_pending_objects"] == 0, [child])
        assert client.info("memory")["mem_not_counted_for_evict"] == 0
        client.execute_command("CONFIG", "RESETSTAT")
        assert count() == 0 and client.info("memory")["lazyfree_pending_objects"] == 0
        client.execute_command("CONFIG", "REWRITE")
    with process(server, [], env, directory / "restart.log") as child:
        wait_for(client.ping, [child])
        assert client.config_get("lazyfree-lazy-server-del") == {"lazyfree-lazy-server-del": "yes"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
    print("Background unlink, replacement, pop, flush, isolation, rollback and rewrite passed.")
