"""Check live RESP configuration, bounded input and durable large values."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import socket
import tempfile

import redis

from verify_network import port, process, wait_for
from verify_tracking import Wire


def connect(number):
    return socket.create_connection(("127.0.0.1", number), timeout=4)


def closed(number):
    try:
        connect(number).close()
    except ConnectionRefusedError:
        return True
    return False


def header(number, size, native=False):
    with connect(number) as sock:
        if native:
            sock.sendall(b"RVT\x01\x03\0\x02\0\0\0\x01k" + size.to_bytes(4, "big"))
            assert sock.recv(1) == b"\x02"
        else:
            sock.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$%d\r\n" % size)
            assert sock.recv(128).startswith(b"-ERR Protocol error: invalid bulk length")


def move(control, original, new, native):
    before = control.config_get("maxclients")
    try:
        control.execute_command("CONFIG SET", "maxclients", 2, "port", native)
    except redis.ResponseError as exc:
        assert "Unable to listen" in str(exc)
    else:
        raise AssertionError("occupied port accepted")
    assert control.config_get("maxclients") == before
    assert control.config_get("port") == {"port": str(original)}
    assert control.config_set("port", new)
    wait_for(lambda: closed(original))
    with closing(Wire(new)) as other:
        assert other.call("PING") == b"+PONG"
        assert control.config_set("maxclients", 1)
        assert control.info("clients")["maxclients"] == 1
        assert other.call("PING") == b"+PONG"
        with connect(new) as rejected, rejected.makefile("rb") as reader:
            assert reader.readline() == b"-ERR max number of clients reached\r\n"
        assert control.config_set("maxclients", 16)
        with closing(Wire(new)) as fresh:
            assert fresh.call("PING") == b"+PONG"
        assert control.config_set("port", 0)
        wait_for(lambda: closed(new))
        assert other.call("PING") == b"+PONG"
        assert control.config_set("port", new)
    assert control.config_rewrite()


def limits(control, resp, native):
    for version in (5, 6, 7, 8):
        response = control.execute_command("LOLWUT", "VERSION", version, 12, 4)
        assert b"RIVET " in response and b"Redis ver." in response
    header(native, 17 << 20, native=True)
    header(resp, (512 << 20) + 1)
    assert control.config_set("proto-max-bulk-len", "1mb")
    header(resp, (1 << 20) + 1)
    try:
        control.setrange("over", 1 << 20, "x")
    except redis.ResponseError:
        assert not control.exists("over")
    else:
        raise AssertionError("SETRANGE did not enforce the bulk size")
    assert control.config_set("proto-max-bulk-len", 512 << 20)
    assert control.config_get("client-query-buffer-limit") == {"client-query-buffer-limit": str(1 << 30)}
    with connect(resp) as sock:
        sock.sendall(b"PING\r\n")
        assert sock.recv(32) == b"+PONG\r\n"
        assert control.config_set("client-query-buffer-limit", 16384)
        sock.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$20000\r\n" + b"\xff" * 18000)
        try:
            assert sock.recv(1) == b""
        except ConnectionResetError:
            pass
    assert control.config_set("client-query-buffer-limit", 1 << 30)
    assert not control.exists("k")
    assert control.setrange("large", 17 << 20, b"\x00last") == (17 << 20) + 5
    assert control.append("large", b"\xff") == (17 << 20) + 6
    assert control.setbit("large", (17 << 23) + 7, 1) == 0
    assert control.getrange("large", -6, -1) == b"\x01last\xff"
    assert control.restore("copy", 0, control.dump("large"))
    assert control.getrange("copy", -6, -1) == b"\x01last\xff"
    value = b"\xff\x00\r\n" * (16 << 20) + b"tail"
    assert control.set("value", value)
    with redis.Redis(port=resp, protocol=3, socket_timeout=30) as client:
        with client.pipeline(transaction=False) as pipe:
            assert pipe.ping().get("value").ping().execute() == [True, value, True]
    assert control.get("value") == value
    assert control.save()


def verify(server, root):
    resp = port()
    native = port()
    while native == resp:
        native = port()
    new = port()
    while new in (resp, native):
        new = port()
    env = {key: val for key, val in os.environ.items() if not key.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{resp}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}")
    with process(server, [], env, root / "default.log") as child, redis.Redis(port=resp) as control:
        wait_for(control.ping, [child])
        header(resp, 17 << 20)
        try:
            control.config_set("port", new)
        except redis.ResponseError:
            pass
        else:
            raise AssertionError("unexpected mutable default listener")
        assert control.ping()
    env.update(RIVET_REDIS_COMPAT="8.0", RIVET_PASSWORD="test-password")
    with process(server, [], env, root / "auth.log") as child:
        with redis.Redis(port=resp, password=env["RIVET_PASSWORD"]) as control:
            wait_for(control.ping, [child])
            header(resp, 17 << 20)
    del env["RIVET_PASSWORD"]
    env.update(RIVET_CONFIG=str(root / "runtime.conf"), RIVET_SNAPSHOT=str(root / "data"))
    with process(server, [], env, root / "profile.log") as child:
        with redis.Redis(port=resp, protocol=2, socket_timeout=60) as control:
            wait_for(control.ping, [child])
            move(control, resp, new, native)
            limits(control, new, native)
    with process(server, [], env, root / "restart.log") as child, redis.Redis(port=new) as control:
        wait_for(control.ping, [child], seconds=60)
        assert closed(resp)
        assert control.info("clients")["maxclients"] == 16
        assert control.strlen("value") == (64 << 20) + 4
        assert control.getrange("value", -8, -1) == b"\xff\x00\r\ntail"
    print("Live listener, rollback, connection limits, RESP2/3, native and pre-auth bounds, snapshot restart passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    with tempfile.TemporaryDirectory() as tmp:
        verify(parser.parse_args().server.resolve(), Path(tmp))
