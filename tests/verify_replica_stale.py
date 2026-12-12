"""Check replica freshness policy across disconnection, rejoin, transactions and native batches."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile

import redis

from verify_native_topology import Client, auth, batch, item
from verify_network import port, process, wait_for
from verify_replication import relay


def denied(call, error):
    try:
        call()
    except redis.ResponseError as exc:
        assert error.lower() in (type(exc).__name__ + " " + str(exc)).lower(), exc
        return
    raise AssertionError(f"expected {error}")


def verify(binary, root):
    used = set()
    def free_port():
        while (n := port()) in used:
            pass
        used.add(n)
        return n

    conf = root / "replica.conf"
    conf.write_text("replica-serve-stale-data yes\n")
    password = "stale-test"
    with ExitStack() as stack:
        def node(label, **extra):
            rp, np = free_port(), free_port()
            env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
            env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                       RIVET_PASSWORD=password, **extra)
            child = stack.enter_context(process(binary, [], env, root / f"{label}.log"))
            c = stack.enter_context(redis.Redis(port=rp, password=password, protocol=2, socket_timeout=6))
            wait_for(c.ping, [child])
            return c, rp, np

        primary, rp, _ = node("primary")
        replica, _, np = node("replica", RIVET_CONFIG=str(conf))
        assert primary.set(b"row", b"\xffone")
        upstream, live = stack.enter_context(relay(rp))
        assert replica.execute_command("REPLICAOF", "127.0.0.1", upstream)
        wait_for(lambda: replica.info("replication")["master_link_status"] == "up" and replica.get("row") == b"\xffone")
        assert replica.config_set("slave-serve-stale-data", "no")
        assert replica.config_get("replica-serve-stale-data") == {"replica-serve-stale-data": "no"}
        assert replica.config_get("slave-serve-stale-data") == {"slave-serve-stale-data": "no"}
        assert replica.config_rewrite()
        assert "replica-serve-stale-data no" in conf.read_text()
        with Client(np) as native:
            assert native.request(auth(1, password.encode()))[1] == []
            assert native.request(batch(2, 0, item(1, b"row")))[1][0][2] == b"\xffone"
            live.clear()
            wait_for(lambda: replica.info("replication")["master_link_status"] == "down")
            denied(lambda: replica.get("row"), "masterdown")
            denied(replica.ping, "masterdown")
            assert native.request(batch(3, 0, item(1, b"row"))) == (b"", (0xffffffff, 9))
            assert native.request(batch(4, 0)) == (b"", (0xffffffff, 9))
            assert replica.echo("ok") == b"ok"
            assert replica.execute_command("EVAL_RO", "#!lua flags=no-writes,allow-stale\nreturn 7", 0) == 7
            denied(lambda: replica.execute_command("EVAL_RO", "#!lua flags=no-writes,allow-stale\n"
                                                   "return redis.call('get','row')", 0), "stale replica")
            assert replica.config_set("replica-serve-stale-data", "yes")
            assert replica.get("row") == b"\xffone"
            assert replica.config_set("replica-serve-stale-data", "no")
            assert primary.set("row", b"two")
            live.set()
            wait_for(lambda: replica.info("replication")["master_link_status"] == "up" and replica.get("row") == b"two")
            assert native.request(batch(5, 0, item(1, b"row")))[1][0][2] == b"two"
            assert replica.execute_command("REPLICAOF", "NO", "ONE") and replica.get("row") == b"two"
    print("Disconnected and connected replicas, configuration aliases and persistence, native reads "
          "and epochs, script command filtering and promotion passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
