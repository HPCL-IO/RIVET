import secrets
import time
from collections import defaultdict

from etcd import Unavailable
from quorum import request_frame
from shard_peer import CutChanged, token
from shard_store import owner, slot


class Transactions:
    def fetch(self, stamp, now, keys):
        if not 1 <= len(keys) <= 64 or not 0 < now < 1 << 63:
            raise ValueError("invalid distributed read set")
        with self.lock:
            state, head, _ = self.cut()
            if token(head) != stamp:
                raise CutChanged("cluster cut changed")
            rows = []
            total = 0
            for key in keys:
                number = slot(key)
                if owner(state, number) != self.member:
                    raise CutChanged("cluster cut changed")
                moving = state["move"]
                if moving and moving["slot"] == number and moving["phase"] != "cleanup":
                    raise Unavailable("slot transfer in progress")
                row = self.volume.lookup(key, now)
                total += len(key) + len(row[1] or b"")
                if total > 1 << 20:
                    raise ValueError("distributed read set exceeds 1 MiB")
                rows.append(row)
            return rows

    def gather(self, state, stamp, now, keys):
        owners = defaultdict(list)
        for key in keys:
            owners[owner(state, slot(key))].append(key)

        def fetch_group(item):
            member, group = item
            if member == self.member:
                return self.fetch(stamp, now, group)
            return self.peers.call(member, "FETCH", stamp, now, *group)

        result = {}
        size = 0
        for rows in self.peers.pool.map(fetch_group, owners.items()):
            for key, image, revision, deadline in rows:
                if key in result or key not in keys:
                    raise Unavailable("unexpected distributed read set")
                size += len(key) + len(image or b"")
                if size > 1 << 20:
                    raise ValueError("distributed read set exceeds 1 MiB")
                result[key] = (image, revision, deadline)
        if len(result) != len(keys):
            raise Unavailable("incomplete distributed read set")
        return result

    def get_key(self, key):
        for _ in range(16):
            with self.lock:
                state, head, _ = self.cut()
            try:
                row = self.gather(
                    state, token(head), time.time_ns() // 1_000_000, [key]
                )[key]
            except CutChanged:
                continue
            image, revision, _ = row
            with self.lock:
                self.cut()
                value = (
                    None
                    if image is None
                    else self.worker.client.call("RVREPL", "VIEW", image)
                )
            return [state["epoch"], revision, value]
        raise Unavailable("concurrent cluster writes")

    def joint(self, commands, mode):
        nonce = secrets.token_hex(16)
        guards = []
        epoch = None
        if mode == "ONE" and commands[0][0].upper() == b"RVCAS":
            args = commands[0]
            if len(args) < 6 or not args[2].isdigit():
                raise ValueError("invalid RVCAS request")
            count = int(args[2])
            end = 3 + 2 * count
            if not 1 <= count <= 64 or end >= len(args):
                raise ValueError("invalid RVCAS guard count")
            epoch = args[1]
            for key, rev in zip(args[3:end:2], args[4:end:2], strict=True):
                if not rev.isdigit():
                    raise ValueError("invalid key revision")
                guards.append((key, int(rev)))
            commands = [args[end:]]
        if any(c[0].upper() == b"RVCAS" for c in commands):
            raise ValueError("nested RVCAS is unavailable")
        frames = b"".join(map(request_frame, commands))
        with self.lock:
            self.cut()
            declared = dict.fromkeys(k for k, _ in guards)
            for command in commands:
                keys = self.worker.client.call("COMMAND", "GETKEYS", *command)
                if not keys:
                    raise ValueError("distributed data commands require declared keys")
                declared.update(dict.fromkeys(keys))
            if not 1 <= len(declared) <= 64:
                raise ValueError("distributed transaction exceeds 64 keys")
        for _ in range(32):
            with self.lock:
                state, head, _ = self.cut()
            try:
                values = self.gather(
                    state, token(head), time.time_ns() // 1_000_000, declared
                )
            except CutChanged:
                continue
            if epoch is not None and (
                epoch != state["epoch"].encode()
                or any(values[k][1] != rev for k, rev in guards)
            ):
                return b"-STALE revision or epoch changed\r\n"
            staged = [
                arg
                for key, (image, _, _) in values.items()
                for arg in (key, image or b"")
            ]
            valid_until = min(
                (r[2] for r in values.values() if r[2] is not None), default=None
            )
            with self.lock:
                if self.cut()[1] != head:
                    continue
                reply, images = self.worker.client.call(
                    "RVREPL", "STAGE", mode, frames, *staged
                )
                if (
                    valid_until is not None
                    and valid_until <= time.time_ns() // 1_000_000
                ):
                    continue
                if not images:
                    return reply
                deliveries = defaultdict(list)
                for key, image in images:
                    if key not in declared:
                        raise ValueError("distributed plan modified an undeclared key")
                    deliveries[owner(state, slot(key))].append([key, image])
                if self.store.store_joint(head, state, deliveries, nonce):
                    return reply
        raise Unavailable("concurrent cluster writes")
