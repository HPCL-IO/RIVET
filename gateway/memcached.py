"""Expose a dedicated RIVET database over memcached TCP."""

import argparse
import os
import socketserver
import ssl
import struct
import time
from collections import Counter
from contextlib import suppress
from pathlib import Path
from threading import BoundedSemaphore, Lock

from backend import ServerError, connect
from cache_store import MAX_NUMBER, MAX_VALUE, Cache, CacheError

HEADER = struct.Struct(">BBHBBHIIQ")
from meta import ALLOWED as META_COMMANDS
from meta import flags as meta_flags
from meta import meta

END = b"\r\n"
VERSION = b"1.6.0-rivet"
STORES = {"set", "add", "replace", "cas", "append", "prepend"}
BINARY = {
    0: "get",
    1: "set",
    2: "add",
    3: "replace",
    4: "delete",
    5: "incr",
    6: "decr",
    7: "quit",
    8: "flush_all",
    9: "getq",
    10: "noop",
    11: "version",
    12: "getk",
    13: "getkq",
    14: "append",
    15: "prepend",
    16: "stats",
    17: "setq",
    18: "addq",
    19: "replaceq",
    20: "deleteq",
    21: "incrq",
    22: "decrq",
    23: "quitq",
    24: "flush_allq",
    25: "appendq",
    26: "prependq",
    28: "touch",
    29: "gat",
    30: "gatq",
    35: "gatk",
    36: "gatkq",
}


def number(raw, maximum=MAX_NUMBER):
    if not raw or not raw.isdigit() or len(raw) > 20 or int(raw) > maximum:
        raise ValueError("invalid number")
    return int(raw)


def ttl(raw):
    if raw.startswith(b"-"):
        number(raw[1:])
        return -1
    return number(raw, (1 << 32) - 1)


def key_name(key, binary=False):
    if not 1 <= len(key) <= 250 or not binary and any(b <= 32 or b == 127 for b in key):
        raise ValueError("invalid key")
    return key


class Listener(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, address, settings):
        self.settings = settings
        self.slots = BoundedSemaphore(settings.max_connections)
        self.lock = Lock()
        self.counters = Counter()
        self.started = time.monotonic()
        super().__init__(address, Connection)

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()

    def count(self, name):
        with self.lock:
            self.counters[name] += 1

    def stats(self):
        with self.lock:
            return {
                b"version": VERSION,
                b"uptime": str(int(time.monotonic() - self.started)).encode(),
                **{k.encode(): str(v).encode() for k, v in self.counters.items()},
            }


class Connection(socketserver.StreamRequestHandler):
    def setup(self):
        self.request.settimeout(90)
        if self.server.settings.tls:
            self.request = self.server.settings.tls.wrap_socket(
                self.request, server_side=True
            )
        super().setup()

    def read_exact(self, n):
        data = self.rfile.read(n)
        if len(data) != n:
            raise EOFError
        return data

    def handle(self):
        s = self.server.settings
        self.server.count("total_connections")
        with suppress(EOFError, OSError):
            try:
                with connect(s.database, s.auth) as upstream:
                    self.cache = Cache(upstream)
                    while first := self.rfile.read(1):
                        if first == b"\x80":
                            if not self.binary(first):
                                break
                        elif not self.text(first):
                            break
            except ServerError:
                self.wfile.write(b"SERVER_ERROR upstream request failed\r\n")

    def text(self, first):
        line = first + self.rfile.readline(65536)
        if len(line) > 65536 or not line.endswith(END):
            self.wfile.write(b"CLIENT_ERROR bad command line format\r\n")
            return False
        fields = line[:-2].split()
        if not fields:
            self.wfile.write(b"ERROR\r\n")
            return True
        op = fields.pop(0).decode("ascii", "replace")
        quiet = op in STORES | {
            "delete",
            "touch",
            "incr",
            "decr",
            "flush_all",
        } and fields[-1:] == [b"noreply"]
        if quiet:
            fields.pop()
        try:
            self.cache.advance_flush()
            response = self.text_command(op, fields)
        except ValueError:
            self.wfile.write(b"CLIENT_ERROR bad command line format\r\n")
            return op not in STORES and op != "ms"
        except CacheError as err:
            if err.status in (1, 2) and op in {"add", "replace", "append", "prepend"}:
                response = b"NOT_STORED"
            elif err.status == 1:
                response = b"NOT_FOUND"
            elif err.status == 2:
                response = b"EXISTS"
            elif err.status == 6:
                response = b"CLIENT_ERROR " + err.message
            else:
                response = b"SERVER_ERROR " + err.message
        if not quiet and response is not None:
            self.wfile.write(response + END)
        return op != "quit"

    def text_command(self, op, fields):
        if op == "mn" and not fields:
            return b"MN"
        if op in META_COMMANDS:
            if not fields or op == "ms" and len(fields) < 2:
                raise ValueError
            key = fields[0]
            data = b""
            if op == "ms":
                n = number(fields[1], MAX_VALUE)
                data = self.read_exact(n)
                if self.read_exact(2) != END:
                    raise ValueError
            options = meta_flags(op, fields[2:] if op == "ms" else fields[1:])
            if b"b" not in options:
                key_name(key)
            return meta(self.cache, op, key, options, data)
        if op in STORES:
            if len(fields) != 4 + (op == "cas"):
                raise ValueError
            key = key_name(fields[0])
            flags, seconds, n = (
                number(fields[1], (1 << 32) - 1),
                ttl(fields[2]),
                number(fields[3], MAX_VALUE),
            )
            cas = number(fields[4]) if op == "cas" else 0
            data = self.read_exact(n)
            if self.read_exact(2) != END:
                raise ValueError
            self.server.count("cmd_set")
            if op == "cas" and cas == 0:
                raise CacheError(2 if self.cache.get(key) else 1, b"CAS mismatch")
            self.cache.mutate(key, op, data, flags, seconds, cas)
            return b"STORED"
        if op in {"get", "gets", "gat", "gats"}:
            touching = op.startswith("gat")
            if len(fields) < 1 + touching:
                raise ValueError
            seconds = ttl(fields.pop(0)) if touching else 0
            keys = [key_name(k) for k in fields]
            self.server.count("cmd_get")
            for key in keys:
                item = self.fetch(key, touching, seconds)
                if item:
                    head = [
                        b"VALUE",
                        key,
                        str(item.flags).encode(),
                        str(len(item.value)).encode(),
                    ]
                    if op.endswith("s"):
                        head.append(str(item.cas).encode())
                    self.wfile.write(b" ".join(head) + END + item.value + END)
            return b"END"
        if op in {"touch", "incr", "decr", "delete"}:
            if len(fields) != (1 if op == "delete" else 2):
                raise ValueError
            key = key_name(fields[0])
            item = self.cache.mutate(
                key,
                op,
                seconds=ttl(fields[1]) if op == "touch" else 0,
                delta=number(fields[1]) if op in {"incr", "decr"} else 0,
            )
            if op == "delete":
                return b"DELETED"
            return b"TOUCHED" if op == "touch" else item.value.rstrip(b" ")
        if op == "flush_all" and len(fields) <= 1:
            self.cache.flush(number(fields[0], (1 << 32) - 1) if fields else 0)
            return b"OK"
        if op == "stats" and not fields:
            for k, v in self.server.stats().items():
                self.wfile.write(b"STAT " + k + b" " + v + END)
            return b"END"
        if op == "version" and not fields:
            return b"VERSION " + VERSION
        if op == "quit" and not fields:
            return None
        return b"ERROR"

    def fetch(self, key, touching, seconds):
        try:
            item = (
                self.cache.mutate(key, "touch", seconds=seconds)
                if touching
                else self.cache.get(key)
            )
        except CacheError as err:
            if err.status != 1:
                raise
            item = None
        self.server.count("get_hits" if item else "get_misses")
        return item

    def binary(self, first):
        _, code, keys, extras, dtype, _, size, opaque, cas = HEADER.unpack(
            first + self.read_exact(23)
        )

        def send(status=0, value=b"", key=b"", extra=b"", stamp=0):
            body = extra + key + value
            self.wfile.write(
                HEADER.pack(
                    0x81,
                    code,
                    len(key),
                    len(extra),
                    0,
                    status,
                    len(body),
                    opaque,
                    stamp,
                )
                + body
            )

        if size > MAX_VALUE + 258 or size < keys + extras:
            send(4, b"invalid frame size")
            return False
        body = self.read_exact(size)
        extra, key, value = (
            body[:extras],
            body[extras : extras + keys],
            body[extras + keys :],
        )
        name = BINARY.get(code, "")
        op = name.removesuffix("q")
        quiet = op != name
        try:
            if dtype or not op:
                raise CacheError(0x81 if not op else 4, b"unsupported request")
            self.cache.advance_flush()
            if op in {"get", "getk", "gat", "gatk"}:
                key_name(key, True)
                touch = op.startswith("gat")
                if value or len(extra) != 4 * touch:
                    raise ValueError
                self.server.count("cmd_get")
                item = self.fetch(key, touch, int.from_bytes(extra, "big"))
                if item:
                    send(
                        0,
                        item.value,
                        key if op.endswith("k") else b"",
                        struct.pack(">I", item.flags),
                        item.cas,
                    )
                elif not quiet:
                    send(1, b"item missing")
            elif op in STORES | {"incr", "decr", "touch", "delete"}:
                key_name(key, True)
                if value and op not in STORES:
                    raise ValueError
                flags = seconds = delta = 0
                initial = None
                if op in {"set", "add", "replace"}:
                    flags, seconds = struct.unpack(">II", extra)
                elif op in {"incr", "decr"}:
                    delta, initial, seconds = struct.unpack(">QQI", extra)
                    if seconds == 0xFFFFFFFF:
                        initial = None
                elif op == "touch":
                    (seconds,) = struct.unpack(">I", extra)
                elif extra:
                    raise ValueError
                if op in STORES:
                    self.server.count("cmd_set")
                item = self.cache.mutate(
                    key, op, value, flags, seconds, cas, delta, initial
                )
                if not quiet:
                    data = (
                        struct.pack(">Q", int(item.value))
                        if op in {"incr", "decr"}
                        else b""
                    )
                    send(0, data, stamp=item.cas if item else 0)
            else:
                if key or value or (extra and op != "flush_all"):
                    raise ValueError
                data = b""
                if op == "flush_all":
                    if len(extra) not in (0, 4):
                        raise ValueError
                    self.cache.flush(int.from_bytes(extra, "big"))
                elif op == "stats":
                    for k, v in self.server.stats().items():
                        send(0, v, key=k)
                elif op == "version":
                    data = VERSION
                if not quiet:
                    send(0, data)
        except (ValueError, struct.error):
            send(4, b"invalid arguments")
        except CacheError as err:
            status = (
                5 if err.status == 1 and op in {"append", "prepend"} else err.status
            )
            send(status, err.message)
        except ServerError:
            send(0x84, b"upstream request failed")
            return False
        return op != "quit"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=11211)
    p.add_argument("--database", type=int, choices=range(16), default=15)
    p.add_argument("--max-connections", type=int, default=256)
    p.add_argument("--cert")
    p.add_argument("--key")
    args = p.parse_args()
    if args.max_connections < 1 or bool(args.cert) != bool(args.key):
        p.error("invalid connection limit or TLS certificate/key pair")
    args.tls = None
    if args.cert:
        args.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        args.tls.load_cert_chain(args.cert, args.key)
    args.auth = None
    if path := os.getenv("RIVET_MEMCACHED_PASSWORD_FILE"):
        args.auth = (
            os.getenv("RIVET_MEMCACHED_USER", "default").encode(),
            Path(path).read_bytes().rstrip(b"\r\n"),
        )
    with Listener((args.host, args.port), args) as listener:
        listener.serve_forever()


if __name__ == "__main__":
    main()
