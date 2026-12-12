import binascii
import hashlib
import hmac
import json
import secrets
import sqlite3
from pathlib import Path

from etcd import RETENTION, Etcd, Unavailable, b64, pack, raw, upper


def slot(key):
    start = key.find(b"{")
    stop = key.find(b"}", start + 1) if start >= 0 else -1
    return (
        binascii.crc_hqx(key[start + 1 : stop] if stop > start + 1 else key, 0) % 16384
    )


def owner(state, number):
    return state["routes"].get(str(number), number * state["count"] // 16384)


class Storage:
    def __init__(self, group, path):
        self.group = b"RIVET shard storage v1/" + group.encode() + b"/"
        self.key = path.read_bytes() if path else None
        self.identity = "plain"
        if self.key is not None:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM

            if len(self.key) != 32:
                raise ValueError("expected a 32-byte storage key")
            self.aead = AESGCM(hmac.digest(self.key, self.group + b"cipher", "sha256"))
            self.identity = hmac.digest(
                self.key, self.group + b"identity", "sha256"
            ).hex()

    def identifier(self, key):
        return (
            key
            if self.key is None
            else hmac.digest(self.key, self.group + b"index/" + key, "sha256")
        )

    def seal(self, purpose, plain):
        if self.key is None:
            return plain
        nonce = secrets.token_bytes(12)
        return nonce + self.aead.encrypt(nonce, plain, self.group + purpose)

    def open(self, purpose, data):
        if self.key is None:
            return data
        from cryptography.exceptions import InvalidTag

        try:
            return self.aead.decrypt(data[:12], data[12:], self.group + purpose)
        except (InvalidTag, ValueError) as exc:
            raise Unavailable("shard storage authentication failed") from exc

    def encode_object(self, key, image):
        if self.key is None:
            return key, image
        ident = self.identifier(key)
        blob = self.seal(b"object/" + ident, len(key).to_bytes(4, "big") + key + image)
        return ident, blob

    def decode_object(self, ident, data):
        if self.key is None:
            return ident, data
        plain = self.open(b"object/" + ident, data)
        n = int.from_bytes(plain[:4], "big")
        key = plain[4 : 4 + n]
        if len(plain) < 4 + n or self.identifier(key) != ident:
            raise Unavailable("invalid encrypted shard key")
        return key, plain[4 + n :]


class Catalogue(Etcd):
    def __init__(self, args, members, storage):
        super().__init__(args)
        self.prefix = b"/rivet/shards/" + args.group.encode("ascii") + b"/"
        self.key = self.prefix + b"head"
        self.count = len(members)
        self.storage = storage
        self.fingerprint = hashlib.sha256(pack([members, storage.identity])).hexdigest()

    def cas(self, key, previous, operations):
        match = {"key": b64(key)}
        if previous is None:
            match.update(target="VERSION", version="0")
        else:
            match.update(target="VALUE", value=b64(previous))
        return self.call("txn", {"compare": [match], "success": operations}).get(
            "succeeded", False
        )

    def state(self):
        encoded, rev = self.entry(self.key)
        if encoded is None:
            fresh = {
                "epoch": secrets.token_hex(16),
                "seq": 0,
                "routes": {},
                "move": None,
                "count": self.count,
                "config": self.fingerprint,
            }
            self.cas(self.key, None, [self.put(self.key, pack(fresh))])
            encoded, rev = self.entry(self.key)
        state = json.loads(encoded)
        if state["config"] != self.fingerprint:
            raise Unavailable("shard membership manifest mismatch")
        return state, encoded, rev

    def disk(self, member, token):
        key = self.prefix + b"volumes/" + str(member).encode()
        value, _ = self.entry(key)
        if value is None:
            self.cas(key, None, [self.put(key, token)])
            value, _ = self.entry(key)
        if value != token:
            raise Unavailable("the assigned shard requires its original volume")

    def checkpoint(self, member):
        return self.prefix + b"applied/" + str(member).encode()

    def verify_generation(self, member, generation):
        remote, _ = self.entry(self.checkpoint(member))
        if int(remote or 0) > generation:
            raise Unavailable(
                "shard volume is behind its acknowledged durable generation"
            )

    def acknowledge(self, member, generation, inbox):
        self.call(
            "txn",
            {
                "success": [
                    self.put(self.checkpoint(member), str(generation).encode()),
                    self.remove(inbox),
                ]
            },
        )

    def inbox(self, member):
        return self.prefix + b"in/" + str(member).encode() + b"/"

    def staged(self, move):
        return self.prefix + b"staged/" + move["id"].encode() + b"/"

    def store_event(self, previous, state, member, images, nonce):
        return self.store_joint(previous, state, {member: images}, nonce)

    def store_joint(self, previous, state, deliveries, nonce):
        seq = state["seq"] + 1

        def record_for(images):
            return self.storage.seal(
                self.event(seq),
                pack(
                    [
                        nonce,
                        [
                            [b64(k), None if image is None else b64(image)]
                            for k, image in sorted(images)
                        ],
                    ]
                ),
            )

        all_images = [row for rows in deliveries.values() for row in rows]
        record = record_for(all_images)
        ops = [
            self.put(self.key, pack(dict(state, seq=seq))),
            self.put(self.event(seq), record),
        ]
        for member, rows in deliveries.items():
            blob = record if len(deliveries) == 1 else record_for(rows)
            ops.append(self.put(self.inbox(member) + f"{seq:020}".encode(), blob))
        if seq > RETENTION:
            ops.append(self.remove(self.event(seq - RETENTION)))
        if self.cas(self.key, previous, ops):
            return True
        existing, _ = self.entry(self.event(seq))
        return existing == record

    def switch(self, previous, state, move, purge=False, saved=None):
        ops = [self.put(self.key, pack(dict(state, move=move)))]
        if saved is not None:
            node, generation = saved
            ops.append(self.put(self.checkpoint(node), str(generation).encode()))
        if purge:
            prefix = self.staged(state["move"])
            ops.append(
                {
                    "request_delete_range": {
                        "key": b64(prefix),
                        "range_end": b64(upper(prefix)),
                    }
                }
            )
        return self.cas(self.key, previous, ops)


class Volume:
    def __init__(self, path, storage):
        self.storage = storage
        path = Path(path)
        self.db = sqlite3.connect(
            path, check_same_thread=False, isolation_level="IMMEDIATE"
        )
        try:
            self.db.execute("PRAGMA locking_mode=EXCLUSIVE")
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            with self.db:
                self.db.execute(
                    "CREATE TABLE IF NOT EXISTS objects(k BLOB PRIMARY KEY, slot INTEGER NOT NULL, image BLOB NOT NULL) WITHOUT ROWID"
                )
                self.db.execute("CREATE INDEX IF NOT EXISTS byslot ON objects(slot,k)")
                columns = {
                    row[1] for row in self.db.execute("PRAGMA table_info(objects)")
                }
                if "revision" not in columns:
                    self.db.execute(
                        "ALTER TABLE objects ADD COLUMN revision INTEGER NOT NULL DEFAULT 0"
                    )
                if "deadline" not in columns:
                    self.db.execute("ALTER TABLE objects ADD COLUMN deadline INTEGER")
                self.db.execute(
                    "CREATE INDEX IF NOT EXISTS deadlines ON objects(deadline) WHERE deadline IS NOT NULL"
                )
                self.db.execute(
                    "CREATE TABLE IF NOT EXISTS metadata(k TEXT PRIMARY KEY, value BLOB NOT NULL) WITHOUT ROWID"
                )
                self.db.execute(
                    "INSERT OR IGNORE INTO metadata VALUES('volume',?)",
                    (secrets.token_hex(16).encode(),),
                )
        except BaseException:
            self.db.close()
            raise

    def get(self, key):
        row = self.db.execute("SELECT value FROM metadata WHERE k=?", (key,)).fetchone()
        return row[0] if row else None

    def set(self, key, value):
        self.db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, value))

    def bind(self, state):
        epoch = state["epoch"].encode()
        current = self.get("epoch")
        if current is None:
            with self.db:
                self.set("epoch", epoch)
        elif current != epoch:
            raise Unavailable("shard volume belongs to a different cluster epoch")
        if self.get("versions-ready") is None:
            with self.db:
                self.db.execute(
                    "UPDATE objects SET revision=? WHERE revision=0", (state["seq"],)
                )
                self.set("versions-ready", b"1")

    def generation(self):
        return int(self.get("generation") or 0)

    def advance(self):
        self.set("generation", str(self.generation() + 1).encode())

    def apply(self, rows, deadline, revision):
        for key, image in rows:
            if image is None:
                self.db.execute(
                    "DELETE FROM objects WHERE k=?", (self.storage.identifier(key),)
                )
            else:
                ident, sealed = self.storage.encode_object(key, image)
                self.db.execute(
                    "INSERT OR REPLACE INTO objects(k,slot,image,deadline,revision) VALUES(?,?,?,?,?)",
                    (ident, slot(key), sealed, deadline(image), revision),
                )

    def inbox(self, store, member, version, deadline):
        start = store.inbox(member)
        for ident, record in store.scan(start, upper(start), version, limit=4):
            seq = int(ident[len(start) :])
            _, encoded = json.loads(self.storage.open(store.event(seq), record))
            rows = [(raw(k), None if v is None else raw(v)) for k, v in encoded]
            if seq > int(self.get("sequence") or 0):
                with self.db:
                    self.apply(rows, deadline, seq)
                    self.set("sequence", str(seq).encode())
                    self.advance()
                yield rows
            store.acknowledge(member, self.generation(), ident)

    def rows(self, number=None, limit=-1, versions=False):
        if number is None:
            rows = self.db.execute("SELECT k,image,revision FROM objects ORDER BY k")
        else:
            rows = self.db.execute(
                "SELECT k,image,revision FROM objects WHERE slot=? ORDER BY k LIMIT ?",
                (number, limit),
            )
        for ident, image, rev in rows:
            key, image = self.storage.decode_object(ident, image)
            yield (key, image, rev) if versions else (key, image)

    def initialize_deadlines(self, inspect):
        if self.get("deadlines-ready") is not None:
            return
        with self.db:
            for key, image in self.rows():
                at = inspect(image)
                if at is not None:
                    self.db.execute(
                        "UPDATE objects SET deadline=? WHERE k=?",
                        (at, self.storage.identifier(key)),
                    )
            self.set("deadlines-ready", b"1")

    def expired(self, now):
        rows = self.db.execute(
            "SELECT k,image FROM objects WHERE deadline<=? ORDER BY deadline LIMIT 64",
            (now,),
        )
        return [self.storage.decode_object(k, blob)[0] for k, blob in rows]

    def page(self, now, after, limit):
        if after is None:
            rows = self.db.execute(
                "SELECT k,image FROM objects WHERE deadline IS NULL OR deadline>? ORDER BY k LIMIT ?",
                (now, limit),
            )
        else:
            rows = self.db.execute(
                "SELECT k,image FROM objects WHERE k>? AND (deadline IS NULL OR deadline>?) ORDER BY k LIMIT ?",
                (after, now, limit),
            )
        for ident, data in rows:
            key, image = self.storage.decode_object(ident, data)
            yield ident, key, image

    def lookup(self, key, now):
        ident = self.storage.identifier(key)
        row = self.db.execute(
            "SELECT image,deadline,revision FROM objects WHERE k=?", (ident,)
        ).fetchone()
        if row is None or row[1] is not None and row[1] <= now:
            return [key, None, 0, None]
        return [key, self.storage.decode_object(ident, row[0])[1], row[2], row[1]]
