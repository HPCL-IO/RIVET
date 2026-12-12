"""Check passive hash-field expiry and WAIT replies against a stock Redis server."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile
import time

import redis

from verify_network import port, process, wait_for


def exercise(client):
    client.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 0)
    results = []

    def reply(*args):
        try:
            value = client.execute_command(*args)
        except redis.ResponseError as exc:
            value = ("error", str(exc))
        results.append((args, value))

    for limit in (64, 0):
        client.config_set("hash-max-listpack-entries", limit)
        client.config_resetstat()
        key = b"hash\x00" + str(limit).encode()
        fields = (b"gone", b"delete", b"read", b"sample", b"live")
        assert client.hset(key, mapping=dict.fromkeys(fields, b"v\xff")) == 5
        assert client.execute_command("HPEXPIRE", key, 60, "FIELDS", 4, *fields[:4]) == [1] * 4
        results.append(("subexpiry before", client.info("keyspace")["db0"]["subexpiry"]))
        time.sleep(0.1)
        reply("EXISTS", key)
        reply("HLEN", key)
        reply("HKEYS", key)
        reply("HVALS", key)
        reply("HGETALL", key)
        reply("HSCAN", key, 0)
        results.append(("after enumeration", client.info("stats")["expired_subkeys"]))
        reply("HDEL", key, b"delete")
        reply("HEXISTS", key, b"read")
        reply("HMGET", key, b"gone", b"gone")
        reply("HLEN", key)
        reply("HRANDFIELD", key)
        reply("HLEN", key)
        results.append(("after deletion", client.info("stats")["expired_subkeys"]))
        results.append(("subexpiry after", client.info("keyspace")["db0"]["subexpiry"]))
        reply("HPEXPIREAT", key, 1, "FIELDS", 1, b"live")
        results.append(("after past deadline", client.info("stats")["expired_subkeys"]))
    client.set("barrier", "written")
    for args in (("WAIT", 0, 0), ("WAIT", -1, 0), ("WAIT", 1, 15), ("WAIT", 1, -1),
                 ("WAIT", 1, 2**63 - 1), ("WAITAOF", 0, 1, 10), ("WAITAOF", 1, 0, 0),
                 ("WAITAOF", 2, 0, 0), ("WAITAOF", 0, -1, 0), ("WAITAOF", 0, 1, 2**63 - 1)):
        reply(*args)
    with client.pipeline() as pipe:
        results.append(("transaction barrier", pipe.set("barrier", "again")
                        .execute_command("WAIT", 5, 0).execute_command("WAITAOF", 0, 5, 0).execute()))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    ports = set()
    while len(ports) < 3:
        ports.add(port())
    local, native, reference = ports
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_ENABLE_DEBUG="1", RIVET_REDIS_COMPAT="8.0",
               RIVET_REDIS_BIND=f"127.0.0.1:{local}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        tmp = Path(folder)
        stock = ["--bind", "127.0.0.1", "--port", str(reference), "--save", "",
                 "--appendonly", "no", "--dir", folder, "--enable-debug-command", "yes"]
        processes = [stack.enter_context(process(args.server, [], env, tmp / "server.log")),
                     stack.enter_context(process(args.redis_server, stock, env, tmp / "reference.log"))]
        clients = [stack.enter_context(redis.Redis(port=p, socket_timeout=3)) for p in (reference, local)]
        for client in clients:
            wait_for(client.ping, processes)
        oracle, actual = map(exercise, clients)
        for expected, got in zip(oracle, actual, strict=True):
            assert expected == got, (expected, got)
        print(f"{len(oracle)} Redis replies and field-expiry accounting checks matched")


if __name__ == "__main__":
    main()
