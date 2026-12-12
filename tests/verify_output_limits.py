"""Exercise output buffer limits on private Rivet and Redis server processes."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import shutil
import socket
import tempfile
import time

import redis
from verify_network import port, process, wait_for


SETTING = "client-output-buffer-limit"
PAYLOAD = b"a" * 8192


def connection(endpoint, name):
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
    sock.settimeout(5)
    sock.connect(("127.0.0.1", endpoint))
    sock.sendall(f"CLIENT SETNAME {name}\r\n".encode())
    assert sock.recv(16) == b"+OK\r\n"
    return sock


def fields(admin, name):
    return next((row for row in admin.client_list() if row["name"] == name), None)


def recv_exact(stream, length):
    while length:
        data = stream.read(min(65536, length))
        assert data, "connection closed while draining"
        length -= len(data)


def fill(admin, name, target):
    for count in range(1, 4097):
        admin.publish("pressure", PAYLOAD)
        if count % 4 == 0:
            state = fields(admin, name)
            if state is None:
                assert target == 0, "closed before the soft interval"
                return count
            if target and int(state["omem"]) >= target:
                return count
    raise AssertionError("output queue did not reach the configured limit")


def scenarios(endpoint):
    with redis.Redis(port=endpoint, decode_responses=True) as admin:
        original = admin.config_get(SETTING)[SETTING]
        try:
            setting = "normal 1mb 2mb 60 replica 3mb 4mb 70 pubsub 5mb 6mb 80"
            assert admin.config_set(SETTING, setting)
            expected = "normal 1048576 2097152 60 slave 3145728 4194304 70 pubsub 5242880 6291456 80"
            assert admin.config_get(SETTING)[SETTING] == expected
            for invalid in ["master 0 0 0", "normal bad 0 0", "normal 0 -1 0", "pubsub 0 4 -1"]:
                try:
                    admin.config_set(SETTING, invalid)
                except redis.ResponseError:
                    pass
                else:
                    raise AssertionError(invalid)
                assert admin.config_get(SETTING)[SETTING] == expected

            assert admin.config_set(SETTING, "normal 100000 0 0")
            admin.set("large", b"v" * 180000)
            admin.set("medium", b"m" * 10000)
            for name, commands in [
                ("normal-single", b"GET large\r\n"),
                ("normal-pipeline", b"GET medium\r\n" * 15),
            ]:
                with connection(endpoint, name) as sock:
                    sock.sendall(commands)
                    assert sock.recv(1) == b"", name
            with connection(endpoint, "normal-exec") as sock:
                sock.sendall(b"MULTI\r\nSET first 1\r\nGET large\r\nSET last 2\r\n")
                stream = sock.makefile("rb")
                with stream:
                    assert stream.readline() == b"+OK\r\n"
                    assert [stream.readline() for _ in range(3)] == [b"+QUEUED\r\n"] * 3
                    sock.sendall(b"EXEC\r\n")
                    assert stream.read(1) == b""
            assert admin.mget("first", "last") == ["1", "2"]
            admin.hset("sample", "field", "v")
            with connection(endpoint, "sample") as sock:
                sock.sendall(b"HRANDFIELD sample -999999999\r\n")
                assert sock.recv(1) == b""
            with connection(endpoint, "missing-sample") as sock:
                sock.sendall(b"HRANDFIELD absent -999999999\r\n")
                assert sock.recv(32) == b"*0\r\n"

            admin.config_set(SETTING, "normal 0 0 0 pubsub 100000 0 0")
            for name, soft in [("pub-hard", False), ("pub-soft", True)]:
                if soft:
                    admin.config_set(SETTING, "pubsub 0 100000 3")
                with connection(endpoint, name) as sock, sock.makefile("rb") as stream:
                    sock.sendall(b"SUBSCRIBE pressure\r\n")
                    recv_exact(stream, len(b"*3\r\n$9\r\nsubscribe\r\n$8\r\npressure\r\n:1\r\n"))
                    if not soft:
                        fill(admin, name, 0)
                        assert fields(admin, name) is None
                        continue
                    count = fill(admin, name, 120000)
                    time.sleep(1.7)
                    assert fields(admin, name) is not None
                    message_size = len(b"*3\r\n$7\r\nmessage\r\n$8\r\npressure\r\n$8192\r\n") + len(PAYLOAD) + 2
                    recv_exact(stream, count * message_size)
                    wait_for(lambda: int(fields(admin, name)["omem"]) == 0, seconds=3)
                    fill(admin, name, 120000)
                    time.sleep(1.7)
                    assert fields(admin, name) is not None
                    wait_for(lambda: fields(admin, name) is None, seconds=5)
            admin.config_set("repl-backlog-size", 8 << 20)
            admin.config_set("repl-diskless-sync-delay", 0)
            admin.config_set(SETTING, "replica 0 256kb 1")
            with connection(endpoint, "replica-reader") as sock, sock.makefile("rb") as stream:
                sock.sendall(b"PSYNC ? -1\r\n")
                header = stream.readline()
                while not header.strip():
                    header = stream.readline()
                    assert header
                assert header.startswith(b"+FULLRESYNC "), header
                blob = stream.readline()
                assert blob.startswith(b"$") and blob[1:].strip().isdigit(), blob
                recv_exact(stream, int(blob[1:].strip()))
                for i in range(4096):
                    admin.set("feed", PAYLOAD)
                    if i % 4 == 0 and int(fields(admin, "replica-reader")["omem"]) >= 512 << 10:
                        break
                else:
                    raise AssertionError("replica output did not build up")
                wait_for(lambda: fields(admin, "replica-reader") is None, seconds=4)
            assert admin.ping()
        finally:
            admin.config_set(SETTING, original)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-server", type=Path, default=shutil.which("redis-server"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
        ports = set()
        while len(ports) != 3:
            ports.add(port())
        endpoint, native, reference = ports
        env = dict(os.environ, RIVET_CONFIG=str(Path(temp) / "rivet.conf"), RIVET_REDIS_COMPAT="8.0", RIVET_REDIS_BIND=f"127.0.0.1:{endpoint}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
        exe = args.server.resolve()
        rivet = stack.enter_context(process(exe, [], env, Path(temp) / "rivet.log"))
        client = stack.enter_context(redis.Redis(port=endpoint))
        wait_for(client.ping, [rivet])
        scenarios(endpoint)
        assert client.config_set(SETTING, "normal 200000 102400 5")
        assert client.config_rewrite()
        saved = client.config_get(SETTING)[SETTING]
        rivet.terminate()
        rivet.wait(timeout=10)
        resumed = stack.enter_context(process(exe, [], env, Path(temp) / "restarted.log"))
        client.connection_pool.disconnect()
        wait_for(client.ping, [resumed])
        assert client.config_get(SETTING)[SETTING] == saved
        print("Rivet output limit scenarios and CONFIG REWRITE restart passed", flush=True)
        if args.redis_server:
            reference_bin = Path(args.redis_server).resolve()
            server = stack.enter_context(process(reference_bin, ["--bind", "127.0.0.1", "--port", str(reference), "--save", "", "--appendonly", "no", "--dir", temp], os.environ, Path(temp) / "redis.log"))
            control = stack.enter_context(redis.Redis(port=reference))
            wait_for(control.ping, [server])
            version = control.info("server")["redis_version"]
            scenarios(reference)
            print(f"Redis {version} output limit scenarios passed", flush=True)


if __name__ == "__main__":
    main()
