"""Compare two disposable memcached endpoints using independent client libraries."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import os
from pathlib import Path
import socket
import struct
import sys
import tempfile
import time

from pymemcache.client.base import Client
from verify_network import port, process, wait_for

ROOT = Path(__file__).resolve().parents[1]
HEADER = struct.Struct(">BBHBBHIIQ")


def meta_exercise(port):
    with (
        socket.create_connection(("127.0.0.1", port), 5) as sock,
        sock.makefile("rb") as stream,
    ):

        def send(cmd, value=None):
            wire = cmd + b"\r\n"
            if value is not None:
                wire += value + b"\r\n"
            sock.sendall(wire)
            line = stream.readline().removesuffix(b"\r\n")
            if line.startswith(b"VA "):
                n = int(line.split()[1])
                data = stream.read(n)
                assert stream.read(2) == b"\r\n"
                return line, data
            return line

        send(b"md meta-case")
        assert send(b"mg meta-case k Otag v") == b"EN kmeta-case Otag"
        assert (
            send(b"ms meta-case 2 E42 F19 k s c Otag", b"12")
            == b"HD kmeta-case s2 c42 Otag"
        )
        assert send(b"mg meta-case v h c f s") == (b"VA 2 h0 c42 f19 s2", b"12")
        assert send(b"mg meta-case C42 v h") == b"HD h1"
        assert send(b"ms meta-case 2 C999 c", b"99") == b"EX c0"
        assert send(b"ma meta-case D8 E43 c v") == (b"VA 2 c43", b"20")
        assert send(b"ma meta-case M- D30 E44 c v") == (b"VA 1 c44", b"0")
        assert send(b"md meta-case I T400 E45") == b"HD"
        assert send(b"mg meta-case v c") == (b"VA 2 c45 X W", b"0 ")
        assert send(b"mg meta-case v c") == (b"VA 2 c45 Z X", b"0 ")
        assert send(b"ms meta-case 1 C45 E46", b"x") == b"HD"
        assert send(b"mg meta-case v c") == (b"VA 1 c46", b"x")
        assert send(b"md meta-case k") == b"HD kmeta-case"
        assert send(b"mg meta-case N300 v c E47") == (b"VA 0 c47 W", b"")
        assert send(b"mg meta-case v") == (b"VA 0 Z", b"")
        assert send(b"md meta-case") == b"HD"
        assert send(b"ms AAEC/w== 2 b E88 k c", b"hi") == b"HD kAAEC/w== b c88"
        assert send(b"mg AAEC/w== b k v") == (b"VA 2 kAAEC/w== b", b"hi")
        assert send(b"md AAEC/w== b") == b"HD"
        sock.sendall(b"mg meta-case q v\r\nms meta-case 2 q\r\nok\r\nmn\r\n")
        assert stream.readline() == b"MN\r\n"
        assert send(b"mg meta-case v") == (b"VA 2", b"ok")
        assert send(b"md meta-case") == b"HD"


def exercise(p):
    addr = ("127.0.0.1", p)
    log = []
    with closing(Client(addr, default_noreply=False, timeout=4)) as c:
        c.flush_all()
        assert c.set(b"binary", b"hi\x00\xff", flags=24)
        assert not c.add(b"binary", b"else")
        assert not c.replace(b"absent", b"else")
        assert c.append(b"binary", b"suffix") and c.prepend(b"binary", b"pre")
        value, token = c.gets("binary")
        log.append(value)
        assert c.cas("binary", b"new", token) and not c.cas("binary", b"old", token)
        assert c.touch("binary", 1)
        assert c.set("pad", b"100") and c.decr("pad", 99) == 1
        assert c.incr("pad", 2**64 - 1) == 0
        assert c.decr("pad", 1) == 0
        assert c.set("parallel", b"0")

        def increment(_):
            with closing(Client(addr, default_noreply=False, timeout=15)) as worker:
                return [worker.incr("parallel", 1) for _ in range(12)]

        with ThreadPoolExecutor(4) as pool:
            assert sorted(
                n for batch in pool.map(increment, range(4)) for n in batch
            ) == list(range(1, 49))
        with socket.create_connection(addr, 3) as sock, sock.makefile("rb") as wire:
            sock.sendall(b"set a 11 0 3 noreply\r\nabc\r\ngets a missing\r\n")
            fields = wire.readline().split()
            assert fields[:4] == [b"VALUE", b"a", b"11", b"3"] and int(fields[4])
            assert wire.read(5) == b"abc\r\n" and wire.readline() == b"END\r\n"
            sock.sendall(b"stats\r\n")
            assert any(
                row.startswith(b"STAT uptime ")
                for row in list(iter(wire.readline, b"END\r\n"))
            )
        with socket.create_connection(addr, 3) as sock, sock.makefile("rb") as wire:
            opaque = 0

            def frame(op, key=b"", value=b"", extra=b"", cas=0, quiet=False):
                nonlocal opaque
                opaque += 1
                body = extra + key + value
                sock.sendall(
                    HEADER.pack(
                        128, op, len(key), len(extra), 0, 0, len(body), opaque, cas
                    )
                    + body
                )
                if quiet:
                    return
                magic, code, kl, el, _, status, n, marker, stamp = HEADER.unpack(
                    wire.read(24)
                )
                assert (magic, code, marker) == (129, op, opaque)
                data = wire.read(n)
                return status, data[:el], data[el : el + kl], data[el + kl :], stamp

            k = b"bin:key"
            assert frame(1, k, b"90", struct.pack(">II", 57, 0))[0] == 0
            status, flags, key, v, stamp = frame(12, k)
            assert (status, int.from_bytes(flags, "big"), key, v) == (
                0,
                57,
                k,
                b"90",
            ) and stamp
            assert frame(1, k, b"94", struct.pack(">II", 57, 0), stamp)[0] == 0
            assert frame(1, k, b"95", struct.pack(">II", 57, 0), stamp)[0] == 2
            assert (
                int.from_bytes(
                    frame(5, k, extra=struct.pack(">QQI", 8, 0, 0xFFFFFFFF))[3], "big"
                )
                == 102
            )
            assert (
                int.from_bytes(
                    frame(6, b"new:n", extra=struct.pack(">QQI", 1, 97, 0))[3], "big"
                )
                == 97
            )
            frame(9, b"missing", quiet=True)
            frame(17, b"quiet", b"set", struct.pack(">II", 0, 0), quiet=True)
            assert frame(10)[0] == 0
            log.append(frame(0, b"quiet")[3])
        c.flush_all(delay=2)
        assert c.set("scheduled", b"yes")
        time.sleep(2.1)
        assert c.get("scheduled") is None and c.get("binary") is None
        assert c.set("later", b"ok") and c.get("later") == b"ok"
        assert c.delete("later") and not c.delete("later")
    return log


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--disposable-memcached-port", type=int)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        ports = set()
        while len(ports) < 3:
            ports.add(port())
        redis, native, cache = ports
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{redis}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
            RIVET_GATEWAY_UPSTREAM_PORT=str(native),
        )
        server = stack.enter_context(process(args.server, [], env, root / "server.log"))

        def ready(p):
            with socket.create_connection(("127.0.0.1", p), 1):
                return True

        wait_for(lambda: ready(native), [server])
        gateway = stack.enter_context(
            process(
                sys.executable,
                [ROOT / "gateway/memcached.py", "--port", str(cache)],
                env,
                root / "cache.log",
            )
        )
        wait_for(lambda: ready(cache), [server, gateway])
        meta_exercise(cache)
        result = exercise(cache)
        if args.disposable_memcached_port:
            meta_exercise(args.disposable_memcached_port)
            assert result == exercise(args.disposable_memcached_port)
        print(
            "Classic, binary and meta frames, CAS, recache arbitration, quiet pipelines, expiration, delayed flush and concurrent arithmetic passed."
        )


if __name__ == "__main__":
    main()
