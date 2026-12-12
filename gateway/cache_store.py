"""Memcached item operations on one dedicated RIVET database."""

import hashlib
import struct
import time
from dataclasses import dataclass

from backend import ServerError

MAX_VALUE = 1 << 20
MAX_NUMBER = (1 << 64) - 1
HEADER = struct.Struct(">IQ")
FLUSH = b"\0memcached:flush"
PREFIX = b"\0memcached:item:"


class CacheError(Exception):
    def __init__(self, status, message):
        self.status = status
        self.message = message
        super().__init__(message)


def expiry(seconds):
    if seconds == 0:
        return []
    if seconds <= 30 * 24 * 3600:
        return ["EX", str(seconds)] if seconds > 0 else ["EXAT", "1"]
    return ["EXAT", str(seconds)]


@dataclass
class Item:
    value: bytes
    flags: int
    cas: int

    @classmethod
    def decode(cls, reply):
        epoch, revision, value = reply
        if value is None:
            return None
        if not isinstance(value, bytes) or len(value) < HEADER.size:
            raise CacheError(0x84, b"invalid cache item")
        flags, cas = HEADER.unpack_from(value)
        if cas == 0:
            stamp = epoch + revision.to_bytes(8, "big")
            cas = (
                int.from_bytes(hashlib.blake2b(stamp, digest_size=8).digest(), "big")
                or 1
            )
        return cls(value[HEADER.size :], flags, cas)


class Cache:
    def __init__(self, client):
        self.client = client

    def stamp(self):
        key = b"\0memcached:next-cas"
        self.client.call("SET", key, str(time.time_ns()), "NX")
        return self.client.call("INCR", key)

    def advance_flush(self):
        epoch, revision, due = self.client.call("RVGET", FLUSH)
        if due is not None and int(due) <= int(time.time()):
            try:
                self.client.call("RVCAS", epoch, "1", FLUSH, str(revision), "FLUSHDB")
            except ServerError as exc:
                if not str(exc).startswith("STALE"):
                    raise

    def flush(self, delay):
        if not delay:
            self.client.call("FLUSHDB")
            return
        due = int(time.time()) + delay if delay <= 30 * 24 * 3600 else delay
        self.client.call("SET", FLUSH, str(due))
        self.advance_flush()

    def get(self, key):
        from meta import META, State

        target, aux = PREFIX + key, META + key
        for _ in range(64):
            self.client.call("WATCH", target, aux)
            item = Item.decode(self.client.call("RVGET", target))
            if item is None:
                self.client.call("UNWATCH")
                return None
            now = int(time.time())
            state = State.load(self.client.call("GET", aux), now)
            state.at, state.hit = now, True
            deadline = self.client.call("PEXPIRETIME", target)
            self.client.call("MULTI", "ROLLBACK")
            self.client.call(
                "SET",
                aux,
                state.encode(),
                *(["PXAT", str(deadline)] if deadline >= 0 else []),
            )
            if self.client.call("EXEC") is not None:
                return item
        raise CacheError(0x86, b"concurrent update; retry")

    def mutate(
        self, key, op, value=b"", flags=0, seconds=0, cas=0, delta=0, initial=None
    ):
        from meta import META, State, expiry_args

        aux = META + key
        key = PREFIX + key
        for _ in range(64):
            self.client.call("WATCH", key, aux)
            current = Item.decode(self.client.call("RVGET", key))
            try:
                command = self.command(
                    key, current, op, value, flags, seconds, cas, delta, initial
                )
            except CacheError:
                self.client.call("UNWATCH")
                raise
            if command[0] == "SET":
                flags, saved = HEADER.unpack_from(command[2])
                if saved == 0:
                    command[2] = (
                        HEADER.pack(flags, self.stamp()) + command[2][HEADER.size :]
                    )
            deadline = (
                self.client.call("PEXPIRETIME", key) if "KEEPTTL" in command else None
            )
            self.client.call("MULTI", "ROLLBACK")
            self.client.call(*command)
            self.client.call("RVGET", key)
            if op == "delete":
                self.client.call("DEL", aux)
            else:
                ttl_args = (
                    expiry_args(
                        deadline // 1000
                        if deadline is not None and deadline >= 0
                        else -1
                    )
                    if deadline is not None
                    else expiry(seconds)
                )
                self.client.call(
                    "SET", aux, State(int(time.time())).encode(), *ttl_args
                )
            result = self.client.call("EXEC")
            if result is not None:
                return Item.decode(result[1])
        raise CacheError(0x86, b"concurrent update; retry")

    @staticmethod
    def command(key, old, op, value, flags, seconds, cas, delta, initial):
        if cas and (old is None or cas != old.cas):
            raise CacheError(1 if old is None else 2, b"CAS mismatch")
        if op == "add" and old:
            raise CacheError(2, b"item exists")
        if old is None and (
            op in {"replace", "append", "prepend", "touch", "delete"}
            or (op in {"incr", "decr"} and initial is None)
        ):
            raise CacheError(1, b"item missing")
        keep = False
        saved_cas = 0
        if op == "delete":
            return ["DEL", key]
        if op == "touch":
            value, flags, saved_cas = old.value, old.flags, old.cas
        elif op in {"append", "prepend"}:
            flags, keep = old.flags, True
            value = old.value + value if op == "append" else value + old.value
        elif op in {"incr", "decr"}:
            if old:
                digits = old.value.rstrip(b" ")
                if not digits.isdigit() or len(digits) > 20 or int(digits) > MAX_NUMBER:
                    raise CacheError(
                        6, b"cannot increment or decrement non-numeric value"
                    )
                n = int(digits)
                number = (n + delta) & MAX_NUMBER if op == "incr" else max(0, n - delta)
                flags, keep = old.flags, True
            else:
                number = initial
            value = str(number).encode().ljust(len(old.value) if old else 0, b" ")
        if len(value) > MAX_VALUE:
            raise CacheError(3, b"object too large for cache")
        return [
            "SET",
            key,
            HEADER.pack(flags, saved_cas) + value,
            *(["KEEPTTL"] if keep else expiry(seconds)),
        ]
