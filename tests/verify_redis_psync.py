"""Exercise FULLRESYNC, byte-offset CONTINUE, backlog overrun and authenticated WAIT."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import socket
import tempfile
import time

import redis

from verify_network import port, process, wait_for
from verify_replication import relay


def protocol_bytes(*args):
    args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n" % len(a) + a + b"\r\n" for a in args)


@contextmanager
def subscription(port, secret):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as sock, sock.makefile("rb") as stream:
        def send(*args):
            sock.sendall(protocol_bytes(*args))
        send("AUTH", secret)
        assert stream.readline() == b"+OK\r\n"
        yield send, stream


def rdb(stream):
    header = stream.readline()
    assert header.startswith(b"$") and header.endswith(b"\r\n"), header
    length = int(header[1:])
    data = stream.read(length)
    assert len(data) == length and data.startswith(b"REDIS")


def raw_readers(writer, observer, primary, secret):
    writer.config_set("repl-ping-replica-period", 3600)
    key, value = b"raw:\xff\x00", b"\r\n$5\x00\xff"
    with subscription(primary, secret) as (send, stream):
        send("SYNC")
        rdb(stream)
        writer.set(key, value)
        expected = protocol_bytes("SELECT", "3") + protocol_bytes("SET", key, value)
        assert stream.read(len(expected)) == expected
        assert writer.wait(1, 60) == 0
    with subscription(primary, secret) as (send, stream):
        send("REPLCONF", "capa", "psync2")
        assert stream.readline() == b"+OK\r\n"
        send("PSYNC", "?", -1)
        kind, history, start = stream.readline().split()
        assert kind == b"+FULLRESYNC" and len(history) == 40
        rdb(stream)
        writer.set(key, value)
        frame = stream.read(len(expected))
        assert frame == expected
        end = int(start) + len(frame)
        assert observer.info("replication")["master_repl_offset"] == end
    with subscription(primary, secret) as (send, stream):
        send("REPLCONF", "capa", "psync2")
        assert stream.readline() == b"+OK\r\n"
        send("PSYNC", history, int(start) + 4)
        assert stream.readline().split() == [b"+CONTINUE", history]
        assert stream.read(len(frame) - 3) == frame[3:]
        send("REPLCONF", "ACK", end)
        assert writer.wait(1, 1000) == 1
        assert writer.execute_command("WAITAOF", 0, 1, 50) == [1, 0]
        send("REPLCONF", "ACK", end, "FACK", end)
        assert writer.execute_command("WAITAOF", 0, 1, 1000) == [1, 1]


def verify(server, stock, root, reference):
    ports = set()
    while len(ports) < 3:
        ports.add(port())
    primary, secondary, native = ports
    def directory(name):
        folder = root / name
        folder.mkdir()
        return folder

    source_dir, target_dir = directory("source"), directory("target")
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    secret = os.urandom(16).hex()
    env.update(RIVET_PASSWORD=secret, RIVET_REDIS_COMPAT="8.0",
               RIVET_JOURNAL=str(source_dir / "journal"), RIVET_FSYNC="always",
               RIVET_REDIS_BIND=f"127.0.0.1:{primary}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
    def redis_args(number, directory):
        return ["--bind", "127.0.0.1", "--port", str(number), "--dir", str(directory),
                "--save", "", "--appendonly", "yes", "--appendfsync", "always",
                "--repl-diskless-sync-delay", "0"]
    with ExitStack() as stack:
        args = redis_args(primary, source_dir) + ["--requirepass", secret] if reference else []
        master = stack.enter_context(process(stock if reference else server, args, env, source_dir / "log"))
        connect = lambda n, password=None: stack.enter_context(redis.Redis(port=n, password=password, protocol=2,
                                                              socket_timeout=6, single_connection_client=True))
        with redis.Redis(port=primary, password=secret) as starter:
            wait_for(starter.ping, [master])
        writer, observer = connect(primary, secret), connect(primary, secret)
        writer.config_set("repl-backlog-size", 32768)
        writer.config_set("repl-ping-replica-period", 1)
        writer.execute_command("SELECT", 3)
        writer.set(b"cut\x00", b"full\xff")
        deadline = int(time.time() * 1000) + 180000
        writer.hset("hfe", mapping={b"ttl": b"value", b"keep": b"v"})
        assert writer.execute_command("HPEXPIREAT", "hfe", deadline, "FIELDS", 1, b"ttl") == [1]
        if not reference:
            for keys, channels in (("~limited:*", "&*"), ("~*", "&public:*")):
                observer.execute_command("ACL", "SETUSER", "scoped", "reset", "on",
                                         ">read-test", keys, channels, "+psync")
                with redis.Redis(port=primary, username="scoped", password="read-test", protocol=2) as scoped:
                    try:
                        scoped.execute_command("PSYNC", "?", -1)
                    except redis.ResponseError as exc:
                        assert "permission" in str(exc).lower() or "allowed" in str(exc).lower(), exc
                    else:
                        raise AssertionError("scoped user obtained a snapshot")
        proxy, link = stack.enter_context(relay(primary))
        args = redis_args(secondary, target_dir) + ["--masterauth", secret, "--replicaof", "127.0.0.1", str(proxy)]
        slave = stack.enter_context(process(stock, args, env, target_dir / "log"))
        children = [master, slave]
        with redis.Redis(port=secondary) as starter:
            wait_for(starter.ping, children)
        replica = connect(secondary)
        replica.execute_command("SELECT", 3)
        wait_for(lambda: replica.get(b"cut\x00") == b"full\xff", children)
        assert replica.execute_command("HPEXPIRETIME", "hfe", "FIELDS", 2, b"ttl", b"keep") == [deadline, -1]
        results = []
        def barriers():
            return writer.execute_command("WAIT", 1, 4000), writer.execute_command("WAITAOF", 1, 1, 4000)
        def count(kind):
            return (observer.info("stats")["sync_full" if kind == "full" else "sync_partial_ok"] if reference
                    else observer.info("replication")["rivet_redis_full_syncs" if kind == "full" else "rivet_redis_partial_syncs"])
        def restored():
            return replica.info("replication")["master_link_status"] == "up"
        def sever():
            link.clear()
            wait_for(lambda: observer.info("replication")["connected_slaves"] == 0 and not restored(), children)
        results.append(barriers())
        full = count("full")
        assert full == 1
        sever()
        with writer.pipeline() as batch:
            batch.execute_command("SELECT", 3)
            batch.hset(b"hash\xff", mapping={b"a\x00": b"one", b"b": b"two"})
            batch.execute_command("HPEXPIREAT", "hfe", deadline + 999, "FIELDS", 1, b"keep")
            batch.set("partial", b"caught-up")
            batch.execute()
        assert writer.execute_command("WAIT", 1, 50) == 0
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(writer.execute_command, "WAIT", 1, 4000)
            time.sleep(0.08)
            assert not waiting.done()
            link.set()
            assert waiting.result(timeout=6) == 1
        wait_for(lambda: replica.get("partial") == b"caught-up", children)
        assert count("full") == full and count("partial") == 1
        assert replica.execute_command("HPEXPIRETIME", "hfe", "FIELDS", 2, b"ttl", b"keep") == [deadline, deadline + 999]
        assert replica.hgetall(b"hash\xff") == {b"a\x00": b"one", b"b": b"two"}
        results.append(barriers())
        sever()
        for i in range(128):
            writer.set(b"bulk", bytes([i]) * 4096)
        writer.set("fallback", "complete")
        link.set()
        wait_for(lambda: replica.get("fallback") == b"complete", children)
        assert count("full") == full + 1 and count("partial") == 1
        assert replica.get(b"bulk") == bytes([127]) * 4096
        replica.execute_command("SELECT", 0)
        assert replica.get("partial") is None and replica.get("fallback") is None
        results.append(barriers())
        if not reference:
            sever()
            raw_readers(writer, observer, primary, secret)
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", default="redis-server")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        modes = []
        for name, reference in (("redis", True), ("rivet", False)):
            (root / name).mkdir()
            modes.append(verify(args.server, args.redis_server, root / name, reference))
        assert modes[0] == modes[1] == [(1, [1, 1])] * 3, modes
        print("Matched full copy, interrupted partial copy, expired backlog, WAIT and WAITAOF with two stock Redis replicas")


if __name__ == "__main__":
    main()
