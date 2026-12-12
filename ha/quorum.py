"""Serve Redis data commands through a RIVET worker and an etcd Raft group."""

import argparse
import hmac
import ipaddress
import json
import re
import secrets
import socketserver
import ssl
import sys
import threading
from pathlib import Path

from etcd import RETENTION, Etcd, Unavailable, raw, upper

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "python"))
from rivet import Client, ServerError

LIMIT = 1024 * 1024


def bulk(value):
    return b"$%d\r\n" % len(value) + value + b"\r\n"


def request_frame(args):
    return b"*%d\r\n" % len(args) + b"".join(map(bulk, args))


class Worker:
    def __init__(self, args):
        self.host, self.port = args.worker_host, args.worker_port
        self.password = args.worker_password_file.read_bytes().rstrip(b"\r\n")
        self.client = None
        self.position = None

    def close(self):
        if self.client:
            self.client.close()
        self.client = self.position = None

    def attach(self):
        if self.client:
            return
        client = Client.connect(self.host, self.port, timeout=10)
        try:
            client.call("AUTH", self.password)
            client.call("RVREPL", "ATTACH")
        except BaseException:
            client.close()
            raise
        self.client = client

    def patch(self, db, key, image):
        args = () if image is None else (image,)
        self.client.call("RVREPL", "PATCH", str(db), key, *args)

    def sync(self, store, head):
        epoch, seq, version, _ = head
        current = self.position
        self.attach()
        if current == (epoch, seq):
            return
        self.position = None
        if (
            current is None
            or current[0] != epoch
            or not 0 <= seq - current[1] <= RETENTION
        ):
            self.client.call("RVREPL", "RESET")
            prefix = store.objects()
            for key, image in store.scan(prefix, upper(prefix), version, limit=16):
                ident = key[len(prefix) :]
                self.patch(ident[0], ident[1:], image)
        else:
            pos = current[1]
            for key, blob in store.scan(
                store.event(pos + 1), store.event(seq + 1), version, limit=8
            ):
                pos += 1
                if key != store.event(pos):
                    raise Unavailable("incomplete committed journal")
                _, db, images = json.loads(blob)
                for key, image in images:
                    self.patch(db, raw(key), None if image is None else raw(image))
            if pos != seq:
                raise Unavailable("missing quorum history")
        self.position = (epoch, seq)


class Node:
    def __init__(self, args):
        self.lock = threading.Lock()
        self.store, self.worker = Etcd(args), Worker(args)

    def call(self, db, frames, mode):
        token = secrets.token_hex(16)
        with self.lock:
            try:
                for _ in range(32):
                    head = self.store.head()
                    self.worker.sync(self.store, head)
                    if mode == "HEAD":
                        epoch, seq = head[:2]
                        return b"*2\r\n" + bulk(epoch.encode()) + b":%d\r\n" % seq
                    reply, images = self.worker.client.call(
                        "RVREPL", "PLAN", str(db), mode, frames
                    )
                    if not images:
                        return reply
                    if self.store.commit(head, db, images, token):
                        self.worker.position = None
                        try:
                            for key, image in images:
                                self.worker.patch(db, key, image)
                            self.worker.position = (head[0], head[1] + 1)
                        except (OSError, EOFError, ServerError):
                            self.worker.close()
                        return reply
                raise Unavailable("quorum write contention")
            except (OSError, EOFError):
                self.worker.close()
                raise Unavailable("local RIVET worker unavailable") from None


def read_args(reader):
    def length(line, tag, limit):
        if not line.startswith(tag) or not line.endswith(b"\r\n"):
            raise ValueError("invalid RESP request")
        digits = line[1:-2]
        if not digits.isdigit() or len(digits) > 10 or int(digits) > limit:
            raise ValueError("request too large")
        return int(digits)

    header = reader.readline(18)
    if not header:
        return None
    argc = length(header, b"*", 4096)
    if argc == 0:
        raise ValueError("empty command")
    args = []
    remaining = LIMIT
    for _ in range(argc):
        size = length(reader.readline(18), b"$", remaining)
        data = reader.read(size)
        if len(data) != size or reader.read(2) != b"\r\n":
            raise ValueError("short RESP frame")
        remaining -= size
        args.append(data)
    return args


class Request(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(60)
        self.db = 0
        self.authed = self.server.password is None
        self.queue = None
        self.queued_size = 0
        while True:
            try:
                args = read_args(self.rfile)
            except (OSError, ValueError):
                return
            if args is None:
                return
            try:
                reply = self.command(args)
            except Unavailable as error:
                reply = b"-TRYAGAIN " + str(error).encode() + b"\r\n"
            except (ServerError, ValueError) as error:
                message = str(error).replace("\r", " ").replace("\n", " ")
                reply = b"-ERR " + message.encode() + b"\r\n"
            try:
                self.wfile.write(reply)
            except OSError:
                return
            if args[0].upper() == b"QUIT":
                return

    def command(self, args):
        op, tail = args[0].upper(), args[1:]
        if op == b"AUTH":
            if len(tail) not in (1, 2):
                return b"-ERR wrong number of arguments\r\n"
            self.authed = (
                (len(tail) == 1 or tail[0] == b"default")
                and self.server.password is not None
                and hmac.compare_digest(tail[-1], self.server.password)
            )
            return b"+OK\r\n" if self.authed else b"-WRONGPASS invalid credentials\r\n"
        if not self.authed:
            return b"-NOAUTH authentication required\r\n"
        if op == b"PING":
            return b"+PONG\r\n" if not tail else bulk(tail[0])
        if op == b"QUIT" or op == b"CLIENT" and tail and tail[0].upper() == b"SETINFO":
            return b"+OK\r\n"
        if op == b"SELECT" and self.queue is None:
            if len(tail) != 1 or not tail[0].isdigit() or not 0 <= int(tail[0]) < 16:
                return b"-ERR invalid database\r\n"
            self.db = int(tail[0])
            return b"+OK\r\n"
        if op == b"RVQUORUMREV" and not tail and self.queue is None:
            return self.server.node.call(self.db, b"", "HEAD")
        if op == b"MULTI":
            if self.queue is not None or [v.upper() for v in tail] not in (
                [],
                [b"ROLLBACK"],
            ):
                return b"-ERR invalid MULTI\r\n"
            self.mode = "ROLLBACK" if tail else "MULTI"
            self.queue, self.queued_size, self.dirty = [], 0, False
            return b"+OK\r\n"
        if op in (b"EXEC", b"DISCARD"):
            frames, self.queue = self.queue, None
            if frames is None or tail:
                return b"-ERR no active transaction\r\n"
            if op == b"DISCARD":
                return b"+OK\r\n"
            if self.dirty:
                return b"-EXECABORT transaction discarded\r\n"
            return self.server.node.call(self.db, b"".join(frames), self.mode)
        frame = request_frame(args)
        if self.queue is not None:
            self.queued_size += len(frame)
            if len(self.queue) >= 1024 or self.queued_size > LIMIT:
                self.dirty = True
                return b"-ERR transaction exceeds request budget\r\n"
            self.queue.append(frame)
            return b"+QUEUED\r\n"
        return self.server.node.call(self.db, frame, "ONE")


class Listener(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def get_request(self):
        connection, peer = super().get_request()
        if self.tls:
            connection.settimeout(5)
            try:
                connection = self.tls.wrap_socket(connection, server_side=True)
            except BaseException:
                connection.close()
                raise
        return connection, peer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--etcd", action="append", required=True)
    p.add_argument("--group", required=True)
    p.add_argument("--etcd-timeout", type=float, default=2)
    p.add_argument("--etcd-ca", type=Path)
    p.add_argument("--etcd-cert", type=Path)
    p.add_argument("--etcd-key", type=Path)
    p.add_argument("--etcd-token-file", type=Path)
    p.add_argument("--worker-host", default="127.0.0.1")
    p.add_argument("--worker-port", type=int, default=6380)
    p.add_argument("--worker-password-file", type=Path, required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--password-file", type=Path)
    p.add_argument("--tls-cert", type=Path)
    p.add_argument("--tls-key", type=Path)
    args = p.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.group) or args.etcd_timeout <= 0:
        p.error("invalid group or etcd timeout")
    if not ipaddress.ip_address(args.host).is_loopback and not args.password_file:
        p.error("a public listener requires a password file")
    if bool(args.tls_cert) != bool(args.tls_key) or bool(args.etcd_cert) != bool(
        args.etcd_key
    ):
        p.error("a certificate requires its private key")
    with Listener((args.host, args.port), Request) as listener:
        listener.node = Node(args)
        listener.password = (
            args.password_file.read_bytes().rstrip(b"\r\n")
            if args.password_file
            else None
        )
        if listener.password == b"":
            p.error("empty listener password")
        listener.tls = None
        if args.tls_cert:
            listener.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            listener.tls.load_cert_chain(args.tls_cert, args.tls_key)
        try:
            listener.serve_forever()
        finally:
            listener.node.worker.close()


if __name__ == "__main__":
    main()
