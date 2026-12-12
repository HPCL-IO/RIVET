"""Copy and verify a quiesced Redis logical database, preserving absolute expiration."""
import argparse
import json
import os
import secrets

import redis
import search_migration
from module_dump import fields as module_fields, vectors as vector_fields

READ_KEY = """
local k=KEYS[1]
local t=redis.call('TYPE',k).ok
if t=='none' then return {} end
local v
if t=='string' then v=redis.call('GET',k)
elseif t=='hash' then
    local entries=redis.call('HGETALL',k)
    local expires={}
    for pos=1,#entries,512 do
        local fields={}
        for i=pos,math.min(pos+511,#entries),2 do fields[#fields+1]=entries[i] end
        local times=redis.pcall('HPEXPIRETIME',k,'FIELDS',#fields,unpack(fields))
        if times.err then
            if string.find(string.lower(times.err),'unknown') then break end
            return redis.error_reply(times.err)
        end
        for j,at in ipairs(times) do
            if at>=0 then expires[#expires+1]=fields[j] expires[#expires+1]=at end
        end
    end
    v={entries,expires}
elseif t=='set' then v=redis.call('SMEMBERS',k)
elseif t=='list' then v=redis.call('LRANGE',k,0,-1)
elseif t=='zset' then v=redis.call('ZRANGE',k,0,-1,'WITHSCORES')
elseif t=='stream' then v=redis.call('XINFO','STREAM',k,'FULL','COUNT',0)
elseif t=='ReJSON-RL' then v=redis.call('JSON.GET',k)
elseif t=='CMSk-TYPE' or t=='MBbloomCF' or t=='TopK-TYPE' or t=='TDIS-TYPE' or t=='vectorset' then v=redis.call('DUMP',k)
elseif t=='TSDB-TYPE' then v={redis.call('TS.INFO',k),redis.call('TS.RANGE',k,'-','+')}
elseif t=='MBbloom--' then
    v={}
    local pos=0
    repeat
        local part=redis.call('BF.SCANDUMP',k,pos)
        pos=part[1]
        if pos~=0 then v[#v+1]=part end
    until pos==0
else return {t} end
return {t,redis.call('PEXPIRETIME',k),v}
"""


def properties(values):
    return dict(zip(values[::2], values[1::2], strict=True))


def stream_state(values):
    info = properties(values)
    if info.get(b"iids-tracked", 0):
        raise ValueError("stream contains producer deduplication records")
    groups = {}
    for group in map(properties, info[b"groups"]):
        if group.get(b"nacked-count", 0):
            raise ValueError("stream contains unowned pending messages")
        groups[group[b"name"]] = (
            group[b"last-delivered-id"], group[b"entries-read"],
            {properties(c)[b"name"] for c in group[b"consumers"]},
            {i: (owner, time, count) for i, owner, time, count in group[b"pending"]},
        )
    return (info[b"last-generated-id"], info[b"entries-added"], info[b"max-deleted-entry-id"],
            dict(info[b"entries"]), groups)


def stream_commands(key, state):
    last, added, deleted, entries, groups = state
    marker = secrets.token_bytes(16)
    yield ("XGROUP", "CREATE", key, marker, "0", "MKSTREAM")
    yield ("XGROUP", "DESTROY", key, marker)
    pending = {i for _, _, _, delivered in groups.values() for i in delivered}
    phantoms = pending.difference(entries)
    order = lambda raw: tuple(map(int, raw.split(b"-")))
    for i in sorted(entries.keys() | phantoms, key=order):
        yield ("XADD", key, i, *entries.get(i, (b"_", b"_")))
    for name, (cursor, read, consumers, delivered) in groups.items():
        options = () if read is None else ("ENTRIESREAD", read)
        yield ("XGROUP", "CREATE", key, name, cursor, *options)
        for consumer in sorted(consumers):
            yield ("XGROUP", "CREATECONSUMER", key, name, consumer)
        for i, (owner, time, count) in delivered.items():
            yield ("XCLAIM", key, name, owner, 0, i, "TIME", time, "RETRYCOUNT", count, "FORCE", "JUSTID")
    if phantoms:
        first = min(map(order, entries), default=None)
        if first is None:
            yield ("XTRIM", key, "MAXLEN", 0)
        else:
            yield ("XTRIM", key, "MINID", min(entries, key=order))
            for i in phantoms:
                if order(i) >= first:
                    yield ("XDEL", key, i)
    yield ("XSETID", key, last, "ENTRIESADDED", added, "MAXDELETEDID", deleted)


def copy_stream(target, key, record):
    stage = b"__rivet_migration__:" + secrets.token_hex(24).encode()
    with target.pipeline() as tx:
        tx.watch(key, stage)
        current = read(tx, key)
        if current == record:
            return 0
        if current is not None or tx.exists(stage):
            raise ValueError(f"destination changed for {key!r}")
        commands = iter(stream_commands(stage, record[2]))
        tx.multi()
        tx.execute_command(*next(commands))
        tx.pexpire(stage, 24 * 60 * 60 * 1000)
        tx.execute()
    try:
        with target.pipeline(transaction=False) as batch:
            for command in commands:
                if command[0] == "XCLAIM":
                    batch.execute_command(*command, parse_justid=True)
                else:
                    batch.execute_command(*command)
                if len(batch) >= 256:
                    batch.execute()
            batch.execute()
        with target.pipeline() as tx:
            tx.watch(key, stage)
            current = read(tx, key)
            if current == record:
                return 0
            staged = read(tx, stage)
            if current is not None or staged is None:
                raise ValueError(f"destination changed for {key!r}")
            if staged[2] != record[2]:
                raise ValueError(f"stream recreation failed for {key!r}")
            tx.multi()
            tx.rename(stage, key)
            if record[1] < 0:
                tx.persist(key)
            else:
                tx.pexpireat(key, record[1])
            tx.execute()
            return 1
    finally:
        target.delete(stage)


def read(client, key):
    item = client.eval(READ_KEY, 1, key)
    if not item:
        return None
    if len(item) != 3:
        raise ValueError(f"unsupported key type {item[0]!r} for {key!r}")
    kind, expires, val = item
    if kind == b"hash":
        val = (properties(val[0]), properties(val[1]))
    elif kind == b"set":
        val = set(val)
    elif kind == b"zset":
        val = [(member, float(score)) for member, score in zip(val[::2], val[1::2], strict=True)]
    elif kind == b"stream":
        val = stream_state(val)
    elif kind == b"ReJSON-RL":
        val = json.dumps(json.loads(val), ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    elif kind == b"TSDB-TYPE":
        info = properties(val[0])
        if info[b"sourceKey"] is not None or info[b"rules"]:
            raise ValueError(f"native time-series snapshot required for compaction links on {key!r}")
        settings = tuple(info[field] for field in (b"retentionTime", b"chunkSize", b"chunkType", b"duplicatePolicy",
                                                    b"ignoreMaxTimeDiff", b"labels"))
        val = (settings, float(info[b"ignoreMaxValDiff"]).hex(), [(t, float(v).hex()) for t, v in val[1]])
    elif kind in (b"CMSk-TYPE", b"MBbloomCF", b"TopK-TYPE", b"TDIS-TYPE"):
        val=module_fields(val)
        if kind==b"TopK-TYPE":
            tag,raw=val[6]
            normalized=bytearray(raw)
            for i in range(0,len(raw),24):
                normalized[i+8:i+16]=bytes(8)
                normalized[i+20:i+24]=bytes(4)
            val[6]=tag,bytes(normalized)
    elif kind==b"vectorset":
        val=vector_fields(val)
    return kind, expires, val


def copy(source, target, include_indexes=False):
    indexes = search_migration.plan(source, target) if include_indexes else {}
    count = 0
    can_expire_fields = None
    can_store_json = None
    can_store_series = None
    checked_modules=set()
    module_query={b"CMSk-TYPE":b"CMS.QUERY", b"MBbloom--":b"BF.EXISTS", b"MBbloomCF":b"CF.EXISTS", b"TopK-TYPE":b"TOPK.QUERY", b"TDIS-TYPE":b"TDIGEST.RANK", b"vectorset":b"VGETATTR"}
    for key in source.scan_iter():
        record = read(source, key)
        if record and record[0] in module_query and record[0] not in checked_modules:
            command=module_query[record[0]]
            probe=b"__rivet_migration__:"+secrets.token_hex(24).encode()
            try:
                target.execute_command(command,probe,b"1")
            except redis.ResponseError as error:
                if not any(reason in str(error).lower() for reason in ("key does not exist","not found")):
                    raise ValueError(f"destination requires {record[0].decode()} support") from error
            checked_modules.add(record[0])
        if record and record[0] == b"TSDB-TYPE" and can_store_series is None:
            probe = b"__rivet_migration__:" + secrets.token_hex(24).encode()
            try:
                target.execute_command("TS.QUERYINDEX", b"migration=" + probe)
            except redis.ResponseError as error:
                raise ValueError("destination requires time-series support") from error
            can_store_series = True
        if record and record[0] == b"ReJSON-RL" and can_store_json is None:
            probe = b"__rivet_migration__:" + secrets.token_hex(24).encode()
            try:
                target.execute_command("JSON.GET", probe)
            except redis.ResponseError as error:
                raise ValueError("destination requires JSON support") from error
            can_store_json = True
        if record and record[0] == b"hash" and record[2][1] and can_expire_fields is None:
            probe = b"__rivet_migration__:" + secrets.token_hex(24).encode()
            try:
                target.execute_command("HPEXPIRETIME", probe, "FIELDS", 1, b"probe")
            except redis.ResponseError as error:
                raise ValueError("destination requires hash field expiration support") from error
            can_expire_fields = True
    for key in target.scan_iter():
        current = read(target, key)
        if current is not None and current != read(source, key):
            raise ValueError(f"destination has a conflicting key {key!r}")
    for key in source.scan_iter():
        record = read(source, key)
        if record is None:
            continue
        kind, expires, value = record
        if kind == b"stream":
            count += copy_stream(target, key, record)
            continue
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
            elif kind in (b"TSDB-TYPE", b"MBbloom--", b"CMSk-TYPE", b"MBbloomCF", b"TopK-TYPE", b"TDIS-TYPE", b"vectorset"):
                payload = source.dump(key)
                if payload is None:
                    raise ValueError(f"source changed for {key!r}")
                tx.restore(key, 0, payload)
            elif kind == b"ReJSON-RL":
                tx.execute_command("JSON.SET", key, "$", value)
            elif kind == b"hash":
                entries, deadlines = value
                items = list(entries.items())
                for start in range(0, len(items), 512):
                    tx.hset(key, mapping=dict(items[start:start + 512]))
                for field, deadline in deadlines.items():
                    tx.execute_command("HPEXPIREAT", key, deadline, "FIELDS", 1, field)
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
    search_migration.apply(target, indexes)
    return count


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=int, required=True, help="logical database (0..15)")
    p.add_argument("--skip-search-indexes", action="store_true", help="copy only data keys")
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
    print(f"Copied {copy(endpoint('RIVET_SOURCE_URL'), endpoint('RIVET_TARGET_URL'), include_indexes=not args.skip_search_indexes)} keys. Both directions verified.")

