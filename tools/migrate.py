"""Copy and verify a quiesced Redis logical database, preserving absolute expiration."""
import argparse
import os

import redis

READ_KEY = """
local k=KEYS[1]
local t=redis.call('TYPE',k).ok
if t=='none' then return {} end
local v
if t=='string' then v=redis.call('GET',k)
elseif t=='hash' then v=redis.call('HGETALL',k)
elseif t=='set' then v=redis.call('SMEMBERS',k)
elseif t=='list' then v=redis.call('LRANGE',k,0,-1)
elseif t=='zset' then v=redis.call('ZRANGE',k,0,-1,'WITHSCORES')
else return {t} end
return {t,redis.call('PEXPIRETIME',k),v}
"""


def read(client, key):
    item = client.eval(READ_KEY, 1, key)
    if not item:
        return None
    if len(item) != 3:
        raise ValueError(f"unsupported key type {item[0]!r} for {key!r}")
    kind, expires, val = item
    if kind == b"hash":
        val = dict(zip(val[::2], val[1::2]))
    elif kind == b"set":
        val = set(val)
    elif kind == b"zset":
        val = [(member, float(score)) for member, score in zip(val[::2], val[1::2], strict=True)]
    return kind, expires, val


def copy(source, target):
    count = 0
    for key in source.scan_iter():
        read(source, key)
    for key in target.scan_iter():
        current = read(target, key)
        if current is not None and current != read(source, key):
            raise ValueError(f"destination has a conflicting key {key!r}")
    for key in source.scan_iter():
        record = read(source, key)
        if record is None:
            continue
        kind, expires, value = record
        with target.pipeline() as tx:
            tx.watch(key)
            existing = read(tx, key)
            if existing is not None:
                if existing != record:
                    raise ValueError(f"destination changed for {key!r}")
                continue
            tx.multi()
            if kind == b"string":
                tx.set(key, value)
            elif kind == b"hash":
                tx.hset(key, mapping=value)
            elif kind == b"set":
                tx.sadd(key, *value)
            elif kind == b"list":
                for start in range(0, len(value), 1024):
                    tx.rpush(key, *value[start:start + 1024])
            elif kind == b"zset":
                for start in range(0, len(value), 1024):
                    tx.zadd(key, dict(value[start:start + 1024]))
            if expires >= 0:
                tx.pexpireat(key, expires)
            tx.execute()
            count += 1
    for left, right in [(source, target), (target, source)]:
        for key in left.scan_iter():
            a, b = read(left, key), read(right, key)
            if a != b and read(left, key) != read(right, key):
                raise ValueError(f"verification failed for {key!r}")
    return count


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=int, required=True, help="logical database (0..15)")
    args = p.parse_args()
    if not 0 <= args.db < 16:
        p.error("--db must be in 0..15")
    def endpoint(name):
        url = os.environ.get(name)
        if not url:
            p.error(f"set {name} to a redis:// or rediss:// URL without a database suffix")
        pool = redis.ConnectionPool.from_url(url)
        if pool.connection_kwargs.get("db", 0) != 0:
            p.error("choose the database using --db")
        pool.connection_kwargs["db"] = args.db
        return redis.Redis(connection_pool=pool, protocol=2)
    print(f"Copied {copy(endpoint('RIVET_SOURCE_URL'), endpoint('RIVET_TARGET_URL'))} keys. Both directions verified.")

