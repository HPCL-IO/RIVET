"""Read RVT/2 snapshot and incremental writes on simultaneous RIVET and Redis replicas."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile

import redis

from verify_native_topology import Client, batch, item
from verify_network import port, process, wait_for, wait_for_port
from verify_rvt2 import GLOBAL, add, put


def verify(binary, redis_server, folder):
    ports = set()
    while len(ports) < 5:
        ports.add(port())
    source, primary_native, replica, replica_native, stock = ports
    address = lambda number: f"127.0.0.1:{number}"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    database = 5
    key, counter, dropped, marker = b"rvt2:\0\xff", b"count", b"removed", b"cut"
    binary_value = bytes(range(256)) * 65

    with ExitStack() as stack:
        def rivet(label, resp, native, **settings):
            child_env = dict(env, RIVET_REDIS_BIND=address(resp), RIVET_NATIVE_BIND=address(native), **settings)
            child = stack.enter_context(process(binary, [], child_env, folder / f"{label}.log"))
            wait_for_port(resp, [child])
            return child

        def reader(number, db=database):
            return stack.enter_context(redis.Redis(port=number, db=db, protocol=2, socket_timeout=4))

        primary = rivet("primary", source, primary_native)
        main = reader(source)
        main.config_set("repl-ping-replica-period", 1)
        writer = stack.enter_context(Client(primary_native))
        epoch, seed = writer.request(batch(1, database, put(key, binary_value), put(dropped, b"present"), add(counter, 9)))
        assert epoch and [row[1:] for row in seed] == [(2, None), (2, None), (4, 9)]
        target = rivet("rivet-replica", replica, replica_native, RIVET_REPLICAOF=address(source))
        stock_args = ["--bind", "127.0.0.1", "--port", str(stock), "--dir", str(folder),
                      "--save", "", "--appendonly", "no", "--replicaof", "127.0.0.1", str(source)]
        other = stack.enter_context(process(redis_server, stock_args, env, folder / "redis-replica.log"))
        procs = [primary, target, other]
        wait_for_port(stock, procs)
        followers = [reader(replica), reader(stock)]
        for follower in followers:
            wait_for(lambda: follower.info("replication")["master_link_status"] == "up", procs)
            assert follower.mget(key, dropped, counter) == [binary_value, b"present", b"9"]

        before = main.execute_command("RVREPLREV")
        _, denied = writer.request(batch(2, database, put(b"rolled-back", b"discard"),
                                         item(3, key, expected=0), epoch=epoch))
        assert denied == (1, 3)
        assert main.execute_command("RVREPLREV") == before
        _, delta = writer.request(batch(3, database, put(key, b"new\0snapshot", seed[0][0]),
                                        add(counter, -13), item(3, dropped), put(marker, b"ready"), epoch=epoch))
        assert [row[1:] for row in delta] == [(2, None), (4, -4), (3, None), (2, None)]
        after = main.execute_command("RVREPLREV")
        assert after == [before[0], before[1] + 1]
        assert followers[0].execute_command("RVWAITREV", *after, 5000) == 1
        for follower in followers:
            wait_for(lambda: follower.get(marker) == b"ready", procs)
            assert follower.mget(key, counter, dropped, b"rolled-back") == [b"new\0snapshot", b"-4", None, None]
        for number in (source, replica, stock):
            assert reader(number, 0).get(key) is None

        readonly = stack.enter_context(Client(replica_native))
        assert readonly.request(batch(4, database, item(1, key)))[1][0][1:] == (1, b"new\0snapshot")
        for mutation in (put(key, b"forbidden"), add(counter, 11), item(3, key)):
            assert readonly.request(batch(5, database, item(1, key), mutation))[1] == (GLOBAL, 7)
        for node in [main, *followers]:
            assert node.mget(key, counter) == [b"new\0snapshot", b"-4"]
        print(f"RVT/2 snapshot, atomic delta, rollback and read-only guards passed with RIVET and "
              f"Redis {followers[1].info('server')['redis_version']} replicas")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        verify(args.server.resolve(), args.redis_server, Path(directory))
