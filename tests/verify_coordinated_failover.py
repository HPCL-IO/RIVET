"""Exercise coordinated primary handoff, rollback, and a lost promotion decision."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import select
import socket
import socketserver
import tempfile
import threading
import time

import redis
from verify_network import port, process, wait_for
from verify_native_topology import Client, batch
from verify_rvt2 import GLOBAL, put
from verify_tls import generate


@contextmanager
def link(primary):
    stalled = threading.Event()
    lose_commit = threading.Event()
    lost = threading.Event()
    shutdown = threading.Event()

    class Relay(socketserver.BaseRequestHandler):
        def handle(self):
            try:
                with socket.create_connection(("127.0.0.1", primary), timeout=2) as upstream:
                    tail = b""
                    while not shutdown.is_set():
                        if stalled.is_set():
                            shutdown.wait(0.01)
                            continue
                        ready, _, _ = select.select([self.request, upstream], [], [], 0.05)
                        for reader in ready:
                            data = reader.recv(65536)
                            if not data:
                                return
                            if reader is upstream and lose_commit.is_set():
                                framed = tail + data
                                if b"$6\r\nCOMMIT\r\n" in framed:
                                    stalled.set()
                                    lost.set()
                                    return
                                tail = framed[-11:]
                            (upstream if reader is self.request else self.request).sendall(data)
            except OSError:
                return

    class Listener(socketserver.ThreadingTCPServer):
        daemon_threads = True

    with Listener(("127.0.0.1", 0), Relay) as listener:
        thread = threading.Thread(target=listener.serve_forever, daemon=True)
        thread.start()
        try:
            yield listener.server_address[1], stalled, lose_commit, lost
        finally:
            shutdown.set()
            listener.shutdown()
            thread.join(3)


def denied(fn, text):
    try:
        fn()
    except redis.ResponseError as err:
        assert text.lower() in str(err).lower(), str(err)
    else:
        raise AssertionError("command unexpectedly succeeded")


def snapshot_case(server, root):
    generate("openssl", root, server_names="DNS:localhost")
    a, b = port(), port()
    authority = str(root / "server-ca.crt")
    stores = [redis.Redis(host="localhost", port=p, protocol=2, ssl=True, ssl_ca_certs=authority) for p in (a, b)]
    envs = [dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{p}",
                 RIVET_TLS_CERT=str(root / "server-a.crt"), RIVET_TLS_KEY=str(root / "server-a.key"),
                 RIVET_REPL_TLS_CA=authority,
                 RIVET_NATIVE_BIND=f"127.0.0.1:{port()}", RIVET_SNAPSHOT=str(root / f"snapshot-{p}.rvt"))
            for p in (a, b)]
    envs[1]["RIVET_REPLICAOF"] = f"localhost:{a}"
    with ExitStack() as stack:
        children = [stack.enter_context(process(server, [], env, root / f"snapshot-{i}.log"))
                    for i, env in enumerate(envs)]
        for client in stores:
            wait_for(client.ping, children)
        source, destination = stores
        assert source.set("checkpoint", b"stored\0value")
        wait_for(lambda: source.wait(1, 250) == 1, children)
        assert source.execute_command("FAILOVER", "TO", "localhost", b, "TIMEOUT", 5000)
        wait_for(lambda: destination.role()[0] == b"master", children)
        children[1].kill()
        children[1].wait(timeout=4)
        replacement = stack.enter_context(process(server, [], envs[1], root / "snapshot-new.log"))
        wait_for(lambda: destination.role()[0] == b"master", [children[0], replacement])
        assert destination.get("checkpoint") == b"stored\0value"
        wait_for(lambda: source.info("replication")["master_link_status"] == "up", [children[0], replacement])
        assert source.info("replication")["master_host"] == "localhost"
    for client in stores:
        client.close()


def verify(server):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        endpoints = set()
        while len(endpoints) < 4:
            endpoints.add(port())
        a, b, na, nb = endpoints
        primary, replica = [redis.Redis(port=p, protocol=2, socket_timeout=6) for p in (a, b)]
        envs = [dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{p}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
                     RIVET_SNAPSHOT=str(root / f"{p}.rvt"), RIVET_JOURNAL=str(root / f"{p}.rvlog"),
                     RIVET_FSYNC="always") for p, native in ((a, na), (b, nb))]
        with link(a) as (proxy, stalled, lose, lost):
            envs[1]["RIVET_REPLICAOF"] = f"127.0.0.1:{proxy}"

            def boot(stack, epoch):
                processes = [stack.enter_context(process(server, [], env, root / f"{idx}-{epoch}.log"))
                             for idx, env in enumerate(envs)]
                for client in (primary, replica):
                    wait_for(client.ping, processes)
                return processes

            def online(client):
                return client.info("replication")["master_link_status"] == "up"

            with ExitStack() as stack, ThreadPoolExecutor(max_workers=2) as pool:
                children = boot(stack, 1)
                native = stack.enter_context(Client(na))
                expected = {f"key:{i}": os.urandom(769) for i in range(64)}
                assert primary.mset(expected)
                wait_for(lambda: primary.wait(1, 100) == 1, children)
                denied(lambda: replica.execute_command("FAILOVER"), "primary")
                denied(lambda: primary.execute_command("FAILOVER", "TO", "127.0.0.1", port()), "target")
                denied(lambda: primary.execute_command("FAILOVER", "FORCE"), "force")
                stalled.set()
                assert primary.set("before", "abort")
                assert primary.execute_command("FAILOVER", "TIMEOUT", 2500)
                writer = pool.submit(primary.set, "after", "abort")
                typed = pool.submit(native.request, batch(1, 0, put(b"typed", b"abort")))
                time.sleep(0.12)
                assert not writer.done() and not typed.done()
                assert primary.execute_command("FAILOVER", "ABORT")
                assert writer.result(timeout=2)
                assert typed.result(timeout=2)[1][0][1:] == (2, None)
                assert primary.execute_command("FAILOVER", "TIMEOUT", 120)
                timer_write = pool.submit(primary.set, "after", "timeout")
                assert timer_write.result(timeout=2)
                wait_for(lambda: primary.info("replication")["master_failover_state"] == "no-failover", children)
                stalled.clear()
                wait_for(lambda: replica.get("after") == b"timeout", children)
                lose.set()
                assert primary.execute_command("FAILOVER", "TO", "127.0.0.1", b, "TIMEOUT", 5000)
                assert lost.wait(6), "source did not emit the promotion decision"
                assert primary.role()[0] == b"slave" and replica.role()[0] == b"slave"
                denied(lambda: primary.set("diverged", 1), "read only")
                denied(lambda: replica.set("diverged", 2), "read only")
                assert native.request(batch(2, 0, put(b"diverged", b"native")))[1] == (GLOBAL, 7)
                denied(lambda: primary.execute_command("FAILOVER", "ABORT"), "abortable")
                for child in children:
                    child.kill()
                    child.wait(timeout=4)
            lose.clear()
            stalled.clear()
            with ExitStack() as stack:
                children = boot(stack, 2)
                wait_for(lambda: replica.role()[0] == b"master" and online(primary), children)
                assert replica.mget(expected) == list(expected.values())
                assert primary.mget(expected) == list(expected.values())
                assert replica.set("committed", "yes")
                wait_for(lambda: primary.get("committed") == b"yes", children)
                wait_for(lambda: primary.info("replication")["master_failover_state"] == "no-failover", children)
                wait_for(lambda: replica.wait(1, 250) == 1, children)
                assert replica.execute_command("FAILOVER")
                wait_for(lambda: primary.role()[0] == b"master" and online(replica), children)
                assert primary.get("committed") == b"yes" and not primary.exists("diverged")
                assert primary.set("last", b"\x00\xff")
                wait_for(lambda: replica.get("last") == b"\x00\xff", children)
        primary.close()
        replica.close()
        snapshot_case(server, root)
    print("Coordinated failover passed write fencing, ABORT, TIMEOUT, lost decision, both process restarts and failback")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    verify(parser.parse_args().server.resolve())
