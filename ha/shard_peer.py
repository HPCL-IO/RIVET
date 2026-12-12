import hashlib
import time
from concurrent.futures import ThreadPoolExecutor

import redis
from etcd import Unavailable


def token(head):
    return hashlib.sha256(head).hexdigest().encode()


class CutChanged(Unavailable):
    pass


class Peers:
    def __init__(self, args, members):
        credential = args.admin_password_file or args.password_file
        password = credential.read_bytes().rstrip(b"\r\n") if credential else None
        tls = {"ssl": True, "ssl_ca_certs": args.peer_ca} if args.tls_cert else {}
        self.clients = [
            redis.Redis(
                host=host,
                port=port,
                username="admin" if password else None,
                password=password,
                protocol=2,
                socket_timeout=5,
                socket_connect_timeout=3,
                **tls,
            )
            for _, host, port in members
        ]
        self.pool = ThreadPoolExecutor(max_workers=min(8, len(members)))

    def close(self):
        self.pool.shutdown()
        for client in self.clients:
            client.close()

    def call(self, i, op, *args):
        try:
            return self.clients[i].execute_command("RVCLUSTER", op, *args)
        except redis.exceptions.TryAgainError as exc:
            if "cluster cut changed" in str(exc):
                raise CutChanged("cluster cut changed") from exc
            raise Unavailable("participant unavailable") from exc
        except redis.RedisError as exc:
            raise Unavailable("shard peer unavailable") from exc


class Snapshot:
    def cut_info(self):
        with self.lock:
            state, head, _ = self.cut()
            return [
                state["epoch"],
                state["seq"],
                token(head),
                time.time_ns() // 1_000_000,
            ]

    def part(self, stamp, now, cursor):
        from shard_store import owner, slot

        if not 0 < now < 1 << 63 or cursor != b"0" and not cursor.startswith(b"1"):
            raise ValueError("invalid snapshot cursor")
        with self.lock:
            state, head, _ = self.cut()
            if stamp != token(head):
                raise CutChanged("cluster cut changed")
            rows = []
            last = None
            size = 0
            for count, (ident, key, image) in enumerate(
                self.volume.page(now, None if cursor == b"0" else cursor[1:], 65)
            ):
                if count == 64 or size > 4 << 20:
                    return [b"1" + last, rows]
                last = ident
                if owner(state, slot(key)) == self.member:
                    rows.append([key, self.worker.client.call("RVREPL", "VIEW", image)])
                    size += len(key) + len(image)
            return [None, rows]

    def snapshot(self):
        for _ in range(8):
            epoch, revision, stamp, now = self.cut_info()

            def read(i, stamp=stamp, now=now):
                cursor = b"0"
                rows = []
                while cursor is not None:
                    if i == self.member:
                        cursor, batch = self.part(stamp, now, cursor)
                    else:
                        cursor, batch = self.peers.call(
                            i, "SNAPSHOTPART", stamp, now, cursor
                        )
                    rows.extend(batch)
                return rows

            try:
                groups = list(self.peers.pool.map(read, range(len(self.members))))
            except CutChanged:
                continue
            if self.cut_info()[2] == stamp:
                return [
                    epoch,
                    revision,
                    [item for group in groups for row in group for item in row],
                ]
        raise Unavailable("snapshot interrupted by concurrent commits")
