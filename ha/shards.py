"""Run one Redis Cluster endpoint with a dedicated RIVET worker and local shard volume."""

import argparse
import hashlib
import hmac
import io
import ipaddress
import json
import re
import secrets
import sqlite3
import ssl
import threading
import time
from pathlib import Path

from etcd import RETENTION, Unavailable, b64, raw, upper
from quorum import Listener, Request, ServerError, Worker, bulk, read_args
from shard_peer import Peers, Snapshot
from shard_store import Catalogue, Storage, Volume, owner, slot
from shard_transaction import Transactions


def resp(value):
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, bytes):
        return bulk(value)
    if isinstance(value, str):
        return bulk(value.encode())
    if isinstance(value, int):
        return b":%d\r\n" % value
    if isinstance(value, float):
        return bulk(str(value).encode())
    if isinstance(value, dict):
        value = [part for item in value.items() for part in item]
    return b"*%d\r\n" % len(value) + b"".join(resp(item) for item in value)


def update_digest(check, key, image):
    for part in (key, image):
        check.update(len(part).to_bytes(8, "big"))
        check.update(part)


def index_id(name):
    return hashlib.sha1(name.encode(), usedforsecurity=False).hexdigest()


class Shards(Snapshot, Transactions):
    def __init__(self, args):
        members = json.loads(args.members.read_text(encoding="utf-8"))
        if not isinstance(members, list) or not 1 <= len(members) <= 256:
            raise ValueError("expected 1 to 256 shard members")
        self.members = []
        for m in members:
            name, host, port = m["name"], m["host"], m["port"]
            if (
                not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
                or not isinstance(host, str)
                or not host
                or not isinstance(port, int)
                or not 1 <= port <= 65535
            ):
                raise ValueError("invalid advertised member")
            self.members.append((name, host, port))
        names = [m[0] for m in self.members]
        if len(set(names)) != len(names) or len({m[1:] for m in self.members}) != len(
            names
        ):
            raise ValueError("shard names and addresses must be unique")
        self.member = names.index(args.node)
        self.ids = [index_id(n) for n in names]
        self.lock = threading.Lock()
        self.storage = Storage(args.group, args.storage_key_file)
        self.volume = Volume(args.volume, self.storage)
        self.store = Catalogue(args, self.members, self.storage)
        self.worker = Worker(args)
        self.peers = Peers(args, self.members)
        self.verified = False
        self.seen = None
        self.move_timeout = args.move_timeout
        self.stop = threading.Event()

    def close(self):
        self.worker.close()
        self.volume.db.close()
        self.peers.close()

    def deadline(self, image):
        return self.worker.client.call("RVREPL", "VIEW", image, "DEADLINE")

    def hydrate(self):
        self.worker.attach()
        self.worker.client.call("RVREPL", "RESET")
        self.volume.initialize_deadlines(self.deadline)
        for key, image in self.volume.rows():
            self.worker.patch(0, key, image)

    def cut(self):
        state, previous, version = self.store.state()
        if not self.verified:
            self.store.disk(self.member, self.volume.get("volume"))
            self.store.verify_generation(self.member, self.volume.generation())
            self.volume.bind(state)
            self.verified = True
        try:
            if not self.worker.client:
                self.hydrate()
                self.seen = None
            if self.seen != state["seq"]:
                for rows in self.volume.inbox(
                    self.store, self.member, version, self.deadline
                ):
                    for key, image in rows:
                        self.worker.patch(0, key, image)
                self.seen = state["seq"]
        except (OSError, EOFError, ServerError):
            self.worker.close()
            self.seen = None
            raise Unavailable("private shard worker unavailable") from None
        return state, previous, version

    def migrate(self, state, previous, version):
        m = state["move"]
        if not m:
            return
        number, source, target = m["slot"], m["source"], m["target"]
        staged = self.store.staged(m)
        phase = m["phase"]
        if phase == "copy" and self.member == source:
            digest = hashlib.sha256()
            count = 0
            for key, image, revision in self.volume.rows(number, versions=True):
                if m.get("version") == 2:
                    image = revision.to_bytes(8, "big") + image
                ident, sealed = self.storage.encode_object(key, image)
                self.store.call(
                    "put", {"key": b64(staged + ident), "value": b64(sealed)}
                )
                update_digest(digest, key, image)
                count += 1
            self.store.switch(
                previous,
                state,
                dict(m, phase="receive", digest=digest.hexdigest(), count=count),
            )
        elif phase == "receive" and self.member == target:
            token = m["id"].encode()
            if self.volume.get("imported") != token:
                digest = hashlib.sha256()
                count = 0
                with self.volume.db:
                    self.volume.db.execute(
                        "DELETE FROM objects WHERE slot=?", (number,)
                    )
                    for path, image in self.store.scan(
                        staged, upper(staged), version, limit=4
                    ):
                        key, image = self.storage.decode_object(
                            path[len(staged) :], image
                        )
                        if slot(key) != number:
                            raise Unavailable("slot transfer contains a mismatched key")
                        update_digest(digest, key, image)
                        revision = state["seq"]
                        if m.get("version") == 2:
                            if len(image) < 8:
                                raise Unavailable("incomplete slot key revision")
                            revision = int.from_bytes(image[:8], "big")
                            image = image[8:]
                        self.volume.apply([(key, image)], self.deadline, revision)
                        count += 1
                    if count != m["count"] or digest.hexdigest() != m["digest"]:
                        raise Unavailable("incomplete slot transfer")
                    self.volume.set("imported", token)
                    self.volume.advance()
                self.worker.close()
            routes = dict(state["routes"])
            if target == number * len(self.members) // 16384:
                routes.pop(str(number), None)
            else:
                routes[str(number)] = target
            self.store.switch(
                previous,
                dict(state, routes=routes),
                dict(m, phase="cleanup"),
                saved=(self.member, self.volume.generation()),
            )
        elif phase == "cleanup" and self.member == source:
            token = m["id"].encode()
            if self.volume.get("retired") != token:
                with self.volume.db:
                    self.volume.db.execute(
                        "DELETE FROM objects WHERE slot=?", (number,)
                    )
                    self.volume.set("retired", token)
                    self.volume.advance()
                self.worker.close()
            self.store.switch(
                previous,
                state,
                None,
                purge=True,
                saved=(self.member, self.volume.generation()),
            )

    def maintenance(self):
        while not self.stop.wait(0.25):
            try:
                with self.lock:
                    state, previous, version = self.cut()
                    self.migrate(state, previous, version)
                    moving = state["move"]
                    expired = [
                        (k, None)
                        for k in self.volume.expired(time.time_ns() // 1_000_000)
                        if owner(state, slot(k)) == self.member
                        and not (moving and moving["slot"] == slot(k))
                    ]
                    if expired:
                        self.store.store_event(
                            previous, state, self.member, expired, secrets.token_hex(16)
                        )
            except (Unavailable, OSError, EOFError, ServerError, sqlite3.Error):
                continue

    def address(self, index):
        _, host, port = self.members[index]
        return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"

    def initiate(self, number, dest):
        if not 0 <= number < 16384 or dest not in self.ids:
            raise ValueError("invalid slot or destination node ID")
        target = self.ids.index(dest)
        end = time.monotonic() + self.move_timeout
        while time.monotonic() < end:
            with self.lock:
                state, previous, version = self.cut()
                source = owner(state, number)
                m = state["move"]
                if m and (m["slot"] != number or m["target"] != target):
                    raise Unavailable("another slot transfer is active")
                if m is None and source == target:
                    return b"+OK\r\n"
                if m is None:
                    if source != self.member:
                        return f"-MOVED {number} {self.address(source)}\r\n".encode()
                    self.store.switch(
                        previous,
                        state,
                        {
                            "id": secrets.token_hex(16),
                            "slot": number,
                            "source": source,
                            "target": target,
                            "phase": "copy",
                            "version": 2,
                        },
                    )
                else:
                    self.migrate(state, previous, version)
            time.sleep(0.03)
        raise Unavailable("slot transfer pending")

    def intervals(self, state):
        start = 0
        previous = owner(state, 0)
        for number in range(1, 16385):
            current = owner(state, number) if number < 16384 else None
            if previous != current:
                yield start, number - 1, previous
                previous, start = current, number

    def cluster(self, args):
        sub = args[0].upper() if args else None
        with self.lock:
            state, _, _ = self.cut()
            if sub == b"KEYSLOT" and len(args) == 2:
                return resp(slot(args[1]))
            if sub == b"MYID" and len(args) == 1:
                return resp(self.ids[self.member])
            if sub == b"SLOTS" and len(args) == 1:
                return resp(
                    [
                        [first, last, [*self.members[i][1:], self.ids[i]]]
                        for first, last, i in self.intervals(state)
                    ]
                )
            if sub == b"SHARDS" and len(args) == 1:
                groups = [[] for _ in self.members]
                for first, last, i in self.intervals(state):
                    groups[i].extend((first, last))
                return resp(
                    [
                        [
                            b"slots",
                            groups[i],
                            b"nodes",
                            [
                                [
                                    b"id",
                                    self.ids[i],
                                    b"port",
                                    port,
                                    b"ip",
                                    host,
                                    b"endpoint",
                                    host,
                                    b"role",
                                    b"master",
                                    b"health",
                                    b"online",
                                ]
                            ],
                        ]
                        for i, (_, host, port) in enumerate(self.members)
                    ]
                )
            if sub == b"NODES" and len(args) == 1:
                ranges = [[] for _ in self.members]
                for first, last, i in self.intervals(state):
                    ranges[i].append(str(first) if first == last else f"{first}-{last}")
                return resp(
                    "".join(
                        f"{self.ids[i]} {self.address(i)}@0 {'myself,' if i == self.member else ''}master - 0 0 1 connected {' '.join(row)}\n"
                        for i, row in enumerate(ranges)
                    )
                )
            if sub == b"INFO" and len(args) == 1:
                return resp(
                    f"cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\ncluster_known_nodes:{len(self.members)}\r\ncluster_size:{len(self.members)}\r\n"
                )
            if sub in (b"COUNTKEYSINSLOT", b"GETKEYSINSLOT") and len(args) == (
                2 if sub == b"COUNTKEYSINSLOT" else 3
            ):
                number = int(args[1])
                if not 0 <= number < 16384:
                    raise ValueError("invalid slot")
                if sub == b"COUNTKEYSINSLOT":
                    return resp(
                        self.volume.db.execute(
                            "SELECT count(*) FROM objects WHERE slot=?", (number,)
                        ).fetchone()[0]
                    )
                limit = int(args[2])
                if not 0 <= limit <= 4096:
                    raise ValueError("invalid count")
                return resp([key for key, _ in self.volume.rows(number, limit)])
            raise ValueError("unsupported CLUSTER subcommand")

    def feed(self, args):
        with self.lock:
            state, _, version = self.cut()
            if len(args) == 1 and args[0].upper() == b"CURSOR":
                return resp([state["epoch"], state["seq"]])
            if len(args) != 4 or args[0].upper() != b"CHANGES":
                raise ValueError("expected CURSOR, CHANGES or MOVE")
            epoch, offset, limit = args[1], int(args[2]), int(args[3])
            if not 1 <= limit <= 4096:
                raise ValueError("invalid page size")
            if (
                epoch != state["epoch"].encode()
                or not max(0, state["seq"] - RETENTION) <= offset <= state["seq"]
            ):
                return b"-LAGGED cluster history unavailable\r\n"
            end = min(offset + limit, state["seq"])
            rows = []
            size = 0
            bounded = False
            for path, blob in self.store.scan(
                self.store.event(offset + 1),
                self.store.event(end + 1),
                version,
                limit=4,
            ):
                if path != self.store.event(offset + len(rows) + 1):
                    raise Unavailable("incomplete shard change feed")
                _, changes = json.loads(self.storage.open(path, blob))
                values = []
                for key, image in changes:
                    values.extend(
                        (
                            raw(key),
                            None
                            if image is None
                            else self.worker.client.call("RVREPL", "VIEW", raw(image)),
                        )
                    )
                frame = resp([offset + len(rows) + 1, values])
                if rows and size + len(frame) > 16 << 20:
                    bounded = True
                    break
                rows.append(frame)
                size += len(frame)
            if not bounded and len(rows) != end - offset:
                raise Unavailable("missing shard change batch")
            return b"*%d\r\n" % len(rows) + b"".join(rows)

    def call(self, db, frames, mode):
        if db != 0 or mode == "HEAD":
            raise ValueError("sharded databases use RVCLUSTER CURSOR and database zero")
        stream = io.BytesIO(frames)
        commands = []
        while (command := read_args(stream)) is not None:
            commands.append(command)
        if not commands:
            return resp([])
        if mode in ("MULTI", "ROLLBACK") or commands[0][0].upper() in (
            b"EVAL",
            b"EVAL_RO",
            b"RVCAS",
        ):
            return self.joint(commands, mode)
        with self.lock:
            nonce = secrets.token_hex(16)
            for _ in range(32):
                state, previous, _ = self.cut()
                slots = set()
                for cmd in commands:
                    keys = self.worker.client.call("COMMAND", "GETKEYS", *cmd)
                    if not keys:
                        raise ValueError("sharded data commands require explicit keys")
                    slots.update(slot(k) for k in keys)
                if len(slots) != 1:
                    return (
                        b"-CROSSSLOT Keys in request do not hash to the same slot\r\n"
                    )
                number = slots.pop()
                holder = owner(state, number)
                if holder != self.member:
                    return f"-MOVED {number} {self.address(holder)}\r\n".encode()
                m = state["move"]
                if m and m["slot"] == number and m["phase"] != "cleanup":
                    raise Unavailable("slot transfer in progress")
                reply, images = self.worker.client.call(
                    "RVREPL", "PLAN", "0", mode, frames
                )
                if any(slot(k) != number for k, _ in images):
                    raise ValueError("data operation touched a different slot")
                if not images:
                    return reply
                if self.store.store_event(previous, state, self.member, images, nonce):
                    return reply
            raise Unavailable("concurrent cluster writes")


class Session(Request):
    def command(self, args):
        try:
            return self.dispatch(args)
        except (sqlite3.Error, OSError, EOFError) as error:
            with self.server.node.lock:
                self.server.node.worker.close()
            raise Unavailable("shard storage or worker unavailable") from error

    def dispatch(self, args):
        op = args[0].upper()
        if op == b"AUTH" and len(args) == 3 and args[1] == b"admin":
            self.admin = self.server.admin is not None and hmac.compare_digest(
                args[2], self.server.admin
            )
            self.authed = self.admin
            return b"+OK\r\n" if self.authed else b"-WRONGPASS invalid credentials\r\n"
        if op == b"AUTH":
            self.admin = False
        if not self.authed:
            return super().command(args)
        if self.queue is None:
            if op == b"CLUSTER":
                return self.server.node.cluster(args[1:])
            if op == b"RVCLUSTER":
                if len(args) >= 5 and args[1].upper() == b"FETCH":
                    if self.server.admin is not None and not getattr(
                        self, "admin", False
                    ):
                        return b"-NOPERM shard peer credentials required\r\n"
                    return resp(self.server.node.fetch(args[2], int(args[3]), args[4:]))
                if len(args) == 3 and args[1].upper() == b"GET":
                    return resp(self.server.node.get_key(args[2]))
                if len(args) == 2 and args[1].upper() == b"SNAPSHOT":
                    return resp(self.server.node.snapshot())
                if len(args) == 2 and args[1].upper() == b"SNAPSHOTCUT":
                    return resp(self.server.node.cut_info())
                if len(args) == 5 and args[1].upper() == b"SNAPSHOTPART":
                    return resp(self.server.node.part(args[2], int(args[3]), args[4]))
                if len(args) == 4 and args[1].upper() == b"MOVE":
                    if self.server.admin is not None and not getattr(
                        self, "admin", False
                    ):
                        return b"-NOPERM administrator required\r\n"
                    return self.server.node.initiate(
                        int(args[2]), args[3].decode("ascii")
                    )
                return self.server.node.feed(args[1:])
            if op == b"SELECT" and args[1:] != [b"0"]:
                return b"-ERR cluster mode supports database zero\r\n"
            if op in (b"READONLY", b"READWRITE"):
                return b"+OK\r\n"
            if op == b"INFO":
                return resp("cluster_enabled:1\r\n")
            if op == b"COMMAND":
                with self.server.node.lock:
                    self.server.node.cut()
                    return resp(
                        self.server.node.worker.client.call("COMMAND", *args[1:])
                    )
        return super().command(args)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--members", type=Path, required=True)
    p.add_argument("--node", required=True)
    p.add_argument("--volume", type=Path, required=True)
    p.add_argument("--storage-key-file", type=Path)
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
    p.add_argument("--port", type=int)
    p.add_argument("--password-file", type=Path)
    p.add_argument("--admin-password-file", type=Path)
    p.add_argument("--move-timeout", type=float, default=15)
    p.add_argument("--peer-ca", type=Path)
    p.add_argument("--tls-cert", type=Path)
    p.add_argument("--tls-key", type=Path)
    args = p.parse_args()
    if (
        not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.group)
        or min(args.etcd_timeout, args.move_timeout) <= 0
    ):
        p.error("invalid group or timeout")
    if not ipaddress.ip_address(args.host).is_loopback and not (
        args.password_file and args.admin_password_file
    ):
        p.error("a public listener requires data and administrator passwords")
    if bool(args.tls_cert) != bool(args.tls_key) or bool(args.etcd_cert) != bool(
        args.etcd_key
    ):
        p.error("certificate and key must be provided together")
    node = Shards(args)
    try:
        with Listener(
            (args.host, args.port or node.members[node.member][2]), Session
        ) as listener:
            listener.node = node
            listener.password = (
                args.password_file.read_bytes().rstrip(b"\r\n")
                if args.password_file
                else None
            )
            listener.admin = (
                args.admin_password_file.read_bytes().rstrip(b"\r\n")
                if args.admin_password_file
                else listener.password
            )
            if listener.password == b"" or listener.admin == b"":
                p.error("empty listener password")
            listener.tls = None
            if args.tls_cert:
                listener.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                listener.tls.load_cert_chain(args.tls_cert, args.tls_key)
            watcher = threading.Thread(target=node.maintenance, daemon=True)
            watcher.start()
            try:
                listener.serve_forever()
            finally:
                node.stop.set()
                watcher.join()
    finally:
        node.close()


if __name__ == "__main__":
    main()
