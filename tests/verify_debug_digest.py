"""Compare dataset and per-key digests with a Redis server using real binary values."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile

import redis

from verify_network import port, process, wait_for_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    addresses = set()
    while len(addresses) < 3:
        addresses.add(port())
    actual, reference, native = addresses
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        opts = dict(env, RIVET_ENABLE_DEBUG="1", RIVET_REDIS_BIND=f"127.0.0.1:{actual}",
                    RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
        rivet = stack.enter_context(process(args.server, [], opts, Path(tmp) / "rivet.log"))
        stock = stack.enter_context(process(args.redis_server, ["--port", str(reference), "--dir", tmp,
            "--enable-debug-command", "yes", "--save", "", "--appendonly", "no"], env, Path(tmp) / "redis.log"))
        clients = []
        for number, child in [(actual, rivet), (reference, stock)]:
            wait_for_port(number, [child])
            clients.append(stack.enter_context(redis.Redis(port=number, single_connection_client=True)))
        commands = [
            ("SET", "s", b"\x00\xff"), ("RPUSH", "l", 17, "bar", "baz"),
            ("SADD", "t", "c", 13, b"\x80"), ("HSET", "h", "x", 1, "y", 2),
            ("ZADD", "z", "1.75", "foo", "1e-17", "bar", "inf", "xyz", "1e18", "large"),
            ("XADD", "x", "1-2", "a", "A", "b", "B"), ("XADD", "x", "3-4", "a", "C"),
            ("PEXPIREAT", "s", 4102444800000),
            ("HPEXPIREAT", "h", 4102444800000, "FIELDS", 1, "x"),
            ("SELECT", 2), ("SET", "s", "other"), ("SELECT", 0),
        ]
        for command in commands:
            for client in clients:
                client.execute_command(*command)
            digests = [c.execute_command("DEBUG", "DIGEST") for c in clients]
            assert digests[0] == digests[1], (command, digests)
        values = [c.execute_command("DEBUG", "DIGEST-VALUE", "s", "l", "t", "h", "z", "x", "missing")
                  for c in clients]
        assert values[0] == values[1]
    print("Dataset and per-key digests match Redis for six object types, two databases and expiration markers.")


if __name__ == "__main__":
    main()
