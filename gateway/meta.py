"""Memcached meta text operations on the item and its co-located metadata."""

import base64
import struct
import time
from dataclasses import dataclass

from cache_store import HEADER, MAX_NUMBER, PREFIX, CacheError, Item

META = b"\0memcached:meta:"
STATE = struct.Struct(">QBBB")
ALLOWED = {
    "mg": b"bcCf hklOqstuvENRT".replace(b" ", b""),
    "ms": b"bcCEFIkOqsTMN",
    "md": b"bcCEIkOqTx",
    "ma": b"bCE NJDTMOqtcvk".replace(b" ", b""),
    "me": b"b",
}
NUMERIC = b"CEFNRTJD"


@dataclass
class State:
    at: int
    hit: bool = False
    won: bool = False
    stale: bool = False

    def encode(self):
        return STATE.pack(self.at, self.hit, self.won, self.stale)

    @classmethod
    def load(cls, raw, now):
        return cls(*STATE.unpack(raw)) if raw is not None else cls(now)


def flags(op, words):
    out = {}
    for word in words:
        key, raw = word[:1], word[1:]
        if not key or key not in ALLOWED[op] or key in out:
            raise ValueError("invalid or duplicate flag")
        if key in NUMERIC:
            if not raw.isdigit() or len(raw) > 20 or int(raw) > MAX_NUMBER:
                raise ValueError("invalid numeric flag")
            if key in b"FNRT" and int(raw) >= 1 << 32:
                raise ValueError("flag exceeds 32 bits")
            out[key] = int(raw)
        elif key == b"O":
            if len(raw) > 32:
                raise ValueError("opaque token is too long")
            out[key] = raw
        elif key == b"M":
            if len(raw) != 1 or raw not in (b"EAPRS" if op == "ms" else b"I+D-"):
                raise ValueError("invalid mode")
            out[key] = raw
        elif raw:
            raise ValueError("unexpected flag argument")
        else:
            out[key] = True
    return out


def deadline(ttl, now):
    if ttl is None or ttl == 0:
        return -1
    return now + ttl if ttl <= 30 * 86400 else ttl


def expiry_args(until):
    return [] if until < 0 else ["EXAT", str(until)]


def response(op, status, key, f, tokens, value=None, extra=()):
    if b"q" in f and (
        (op == "mg" and status == b"EN") or (op != "mg" and status in (b"HD", b"VA"))
    ):
        return None
    row = [status] if value is None else [b"VA", str(len(value)).encode()]
    for flag in f:
        if flag == b"O":
            row.append(flag + f[flag])
        elif flag == b"k":
            row.append(b"k" + key)
            if b"b" in f:
                row.append(b"b")
        elif flag in tokens:
            row.append(flag + str(tokens[flag]).encode())
    row.extend(extra)
    return b" ".join(row) + (b"\r\n" + value if value is not None else b"")


def meta(cache, op, wirekey, f, data=b""):
    key = base64.b64decode(wirekey, validate=True) if b"b" in f else wirekey
    if not 1 <= len(key) <= 250:
        raise ValueError("invalid key")
    target, aux = PREFIX + key, META + key
    conn = cache.client
    for _ in range(64):
        conn.call("WATCH", target, aux)
        try:
            old = Item.decode(conn.call("RVGET", target))
            now = int(time.time())
            state = State.load(conn.call("GET", aux), now)
            at = int(conn.call("PEXPIRETIME", target))
            until = at // 1000 if at >= 0 else -1
            result, commands = evaluate(
                op, wirekey, f, data, old, state, now, until, target, aux, cache.stamp
            )
            conn.call("MULTI", "ROLLBACK")
            for command in commands:
                conn.call(*command)
            if conn.call("EXEC") is not None:
                return result
        finally:
            conn.call("UNWATCH")
    raise CacheError(0x86, b"concurrent update; retry")


def evaluate(op, key, f, data, item, state, now, until, target, aux, next_stamp):
    def stamp():
        return f[b"E"] if b"E" in f else next_stamp()

    def out(code, tokens=None, value=None, extra=()):
        return response(op, code, key, f, tokens or {}, value, extra)

    def store(item):
        return [
            "SET",
            target,
            HEADER.pack(item.flags, item.cas) + item.value,
            *expiry_args(until),
        ]

    def record():
        return ["SET", aux, state.encode(), *expiry_args(until)]

    if op == "me":
        if item is None:
            return b"EN", []
        return (
            b"ME "
            + key
            + f" exp={max(-1, until - now)} la={max(0, now - state.at)} cas={item.cas} fetch={'yes' if state.hit else 'no'} cls=0 size={len(item.value) + HEADER.size}".encode()
        ), []
    cas = f.get(b"C")
    stale_write = (
        op == "ms" and b"I" in f and item and cas is not None and cas < item.cas
    )
    if (
        op != "mg"
        and cas is not None
        and (not item or (cas != item.cas and not stale_write))
    ):
        return out(
            b"NF" if not item else b"EX",
            {b"c": 0, b"s": len(data)} if op == "ms" else {},
        ), []
    if op == "mg":
        created = item is None
        if created and b"N" not in f:
            return out(b"EN"), []
        if created:
            item = Item(b"", 0, stamp())
            until = deadline(f[b"N"], now)
            state = State(now)
        if b"T" in f:
            until = deadline(f[b"T"], now)
        ttl = max(0, until - now) if until >= 0 else -1
        tokens = {
            b"f": item.flags,
            b"c": item.cas,
            b"h": int(state.hit),
            b"l": max(0, now - state.at),
            b"t": ttl,
            b"s": len(item.value),
        }
        extra = [b"X"] if state.stale else []
        modified = created or b"T" in f
        if state.won:
            extra.insert(0, b"Z")
        elif created or state.stale or (b"R" in f and 0 <= ttl < f[b"R"]):
            state.won = True
            extra.append(b"W")
        if b"u" not in f:
            state.at = now
            state.hit = True
        cmds = []
        if modified:
            cmds.append(store(item))
        cmds.append(record())
        value = item.value if b"v" in f and cas != item.cas else None
        return out(b"HD", tokens, value, extra), cmds
    if op == "md":
        if not item:
            return out(b"NF"), []
        if b"I" not in f and b"x" not in f:
            return out(b"HD"), [["DEL", target, aux]]
        if b"x" in f:
            item.value = b""
        if b"I" in f:
            state.stale = True
            state.won = False
            item.cas = stamp()
            if b"T" in f:
                until = deadline(f[b"T"], now)
        return out(b"HD"), [store(item), record()]
    if op == "ms":
        mode = f.get(b"M", b"S")
        if (mode == b"E" and item) or (
            not item and (mode == b"R" or mode in (b"A", b"P") and b"N" not in f)
        ):
            return out(b"NS", {b"c": 0, b"s": len(data)}), []
        if mode in (b"A", b"P") and item:
            data = item.value + data if mode == b"A" else data + item.value
            flags = item.flags
        else:
            until = deadline(f.get(b"T", f.get(b"N", 0)), now)
            flags = f.get(b"F", 0)
        if len(data) > 1 << 20:
            raise CacheError(3, b"object too large for cache")
        item = Item(data, flags, stamp())
        state = State(now, stale=bool(stale_write))
        return out(b"HD", {b"c": item.cas, b"s": len(data)}), [store(item), record()]
    if not item:
        if b"N" not in f:
            return out(b"NF"), []
        n = f.get(b"J", 0)
        until = deadline(f[b"N"], now)
        item = Item(b"", 0, 0)
        state = State(now)
    else:
        digits = item.value.rstrip(b" ")
        if not digits.isdigit() or len(digits) > 20 or int(digits) > MAX_NUMBER:
            raise CacheError(6, b"cannot increment or decrement non-numeric value")
        delta = f.get(b"D", 1)
        n = (
            max(0, int(digits) - delta)
            if f.get(b"M") in (b"D", b"-")
            else (int(digits) + delta) & MAX_NUMBER
        )
    if b"T" in f:
        until = deadline(f[b"T"], now)
    numeric = str(n).encode()
    item.value = numeric.ljust(len(item.value), b" ")
    item.cas = stamp()
    ttl = max(0, until - now) if until >= 0 else -1
    return out(b"HD", {b"c": item.cas, b"t": ttl}, numeric if b"v" in f else None), [
        store(item),
        record(),
    ]
