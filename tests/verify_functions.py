"""Verify Lua libraries, journal recovery and interchange with a disposable Redis instance."""
import argparse
import hashlib
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from contextlib import contextmanager

import redis

from verify_network import port, process, wait_for, wait_for_port


LIBRARY = b"""#!lua name=Shelf
redis.register_function{
  function_name='lookup', description='read a key and return the argument',
  flags={'no-writes'}, callback=function(keys, args)
    return {redis.call('get',keys[1]), args[1]}
  end
}
redis.register_function('store', function(keys, args)
  return redis.call('set', keys[1], args[1])
end)
redis.register_function{
  function_name='restricted', flags={'no-writes'}, callback=function(keys)
    return redis.call('set',keys[1],'changed')
  end
}
local previous_call, previous_pack
redis.register_function('cached_call', function()
  previous_call = previous_call or redis.call
  previous_pack = previous_pack or cmsgpack.pack
  assert(previous_pack(9) == string.char(9))
  return previous_call('ping')
end)
"""
# The configured deadline must interrupt this loop at any processor speed.
LOOP = "while true do end"


def expect_error(action, word=None):
    try:
        action()
    except redis.ResponseError as error:
        assert word is None or word.lower() in str(error).lower(), str(error)
    else:
        raise AssertionError("expected an error")


def client(rp, db=0, timeout=4):
    return redis.Redis(port=rp, db=db, protocol=3, socket_timeout=timeout, single_connection_client=True)


def exercise(db):
    cmd = db.execute_command
    assert db.eval("return _G", 0) == []
    assert db.eval("return {bit.tohex(bit.rol(1,31)), bit.arshift(-4,1), bit.bxor(13,3), bit.bswap(1)}", 0) == [b"80000000", -2, 14, 16777216]
    blob = bytes(range(256))
    assert db.eval("return cmsgpack.unpack(cmsgpack.pack(ARGV[1]))", 0, blob) == blob
    assert db.eval("local a=cjson.decode(ARGV[1]); return {a.name, a.list[2], cjson.decode(cjson.encode(a)).list[1]}", 0,
                   '{"name":"binary","list":[11,22]}') == [b"binary", 22, 11]
    assert db.eval("local s=cmsgpack.pack(1,2); local o,v=cmsgpack.unpack_one(s); local e,w=cmsgpack.unpack_one(s,o); return {o,v,e,w}", 0) == [1, 1, -1, 2]
    expect_error(lambda: db.eval("return cmsgpack.unpack(ARGV[1])", 0, bytes([218, 1])), "Missing bytes in input")
    expect_error(lambda: db.eval("return unpack({}, -2, 2147483647)", 0), "too many results to unpack")
    assert db.ping()
    assert db.eval("return select('#',unpack({},1,-1))", 0) == 0
    assert db.eval("return {unpack({[-1]=7,[0]=8,9},-1,1)}", 0) == [7, 8, 9]
    assert db.eval("return select('#',unpack({},-1,5))", 0) == 7

    assert db.eval("return _G.redis.call('PING')", 0) == b"PONG"
    expect_error(lambda: db.eval("_G.intruder=1", 0))
    assert db.eval("local t=setmetatable({}, {__index={answer=42}}); return {t.answer,rawget(t,'answer') or 0}", 0) == [42, 0]
    expect_error(lambda: db.eval("setmetatable(_G, {})", 0))
    cmd("FUNCTION", "FLUSH", "SYNC")
    assert db.function_load(LIBRARY) == b"Shelf"
    assert db.fcall("STORE", 1, "fixture", b"\xff\0") == b"OK"
    assert db.fcall_ro("Lookup", 1, "fixture", "second") == [b"\xff\0", b"second"]
    assert db.fcall("cached_call", 0) == db.fcall("cached_call", 0) == b"PONG"
    expect_error(lambda: db.fcall_ro("store", 1, "fixture", "bad"), "write")
    expect_error(lambda: db.fcall("restricted", 1, "fixture"), "write")
    assert db.get("fixture") == b"\xff\0"
    for action in [
        lambda: db.function_load(LIBRARY),
        lambda: db.function_load(b"#!lua name=Other\nredis.register_function('lookup',function() end)"),
        lambda: db.function_load(b"#!lua name=Shelf\nlocal x=math; redis.register_function('bad',function() end)", replace=True),
        lambda: db.function_load(b"#!lua name=Shelf\nredis.register_function('bad',function() end); broken()", replace=True),
        lambda: cmd("FUNCTION", "DELETE", "shelf"),
    ]:
        expect_error(action)
        assert db.fcall_ro("lookup", 1, "fixture", "still here")[-1] == b"still here"
    details = cmd("FUNCTION", "LIST", "LIBRARYNAME", "sHe*", "WITHCODE")
    assert len(details) == 1 and details[0][b"library_code"] == LIBRARY
    lookup = next(item for item in details[0][b"functions"] if item[b"name"] == b"lookup")
    assert list(lookup[b"flags"]) == [b"no-writes"] and lookup[b"description"]
    assert cmd("FUNCTION", "STATS")[b"engines"][b"LUA"][b"functions_count"] == 4
    expect_error(lambda: cmd("SCRIPT", "KILL"), "scripts in execution")
    expect_error(lambda: cmd("FUNCTION", "KILL"), "scripts in execution")
    read = "return redis.call('get', KEYS[1])"
    assert db.eval_ro(read, 1, "fixture") == b"\xff\0"
    digest = db.script_load(read)
    assert db.evalsha_ro(digest, 1, "fixture") == b"\xff\0"
    for source in ["redis.call('set',KEYS[1],'x')", "#!lua\nreturn 1"]:
        expect_error(lambda: db.eval_ro(source, 1, "fixture"), "write")
    expect_error(lambda: db.eval("#!lua flags=no-writes\nreturn redis.call('del',KEYS[1])", 1, "fixture"), "write")
    assert b"write" in db.eval_ro("return redis.pcall('set',KEYS[1],'bad').err", 1, "fixture").lower()
    assert b"strings or integers" in db.eval("return redis.pcall('get',{}).err",0)
    assert db.eval("return redis.acl_check_cmd('GET',KEYS[1])", 1, "fixture") == 1
    assert db.eval("return redis.sha1hex(ARGV[1])", 0, "abc") == hashlib.sha1(b"abc").hexdigest().encode()
    assert db.eval("redis.setresp(3); return {false,{double=1.25},{map={x=1}}}", 0) == [False, 1.25, {b"x": 1}]
    assert db.eval("return redis.status_reply('ready')", 0) == b"ready"
    assert db.eval("return {big_number='1234567890123456789012345'}", 0) == 1234567890123456789012345
    assert db.eval("return {verbatim_string={format='txt',string='sample'}}", 0) == b"sample"
    expect_error(lambda: db.eval("return redis.error_reply('rejected')", 0), "rejected")
    dump = cmd("FUNCTION", "DUMP")
    expect_error(lambda: cmd("FUNCTION", "RESTORE", dump, "APPEND"))
    altered = bytes([dump[0] ^ 1]) + dump[1:]
    expect_error(lambda: cmd("FUNCTION", "RESTORE", altered, "FLUSH"), "checksum")
    assert db.fcall("cached_call", 0) == b"PONG"
    cmd("FUNCTION", "DELETE", "Shelf")
    expect_error(lambda: db.fcall("cached_call", 0), "not found")
    cmd("FUNCTION", "RESTORE", dump, "APPEND")
    cmd("FUNCTION", "RESTORE", dump, "REPLACE")
    cmd("FUNCTION", "FLUSH", "ASYNC")
    assert cmd("FUNCTION", "LIST") == []
    cmd("FUNCTION", "RESTORE", dump, "FLUSH")
    return dump


def check_catalog(db):
    db.function_flush()
    for i in range(80):
        name = f"slot_{i}"
        source = f"""#!lua name={name}
local calls = 0
redis.register_function('{name}', function()
  calls = calls + 1
  return calls
end)"""
        assert db.function_load(source) == name.encode()
    before = db.info("memory")["used_memory_vm_functions"]
    db.config_set("maxmemory", db.info("memory")["used_memory_dataset"] + 512)
    try:
        expect_error(lambda: db.fcall("SLOT_79", 0), "budget")
        assert db.info("memory")["used_memory_vm_functions"] == before
    finally:
        db.config_set("maxmemory", 0)
    assert db.fcall("SLOT_79", 0) == 1
    assert db.fcall("slot_79", 0) == 2
    assert db.info("memory")["used_memory_vm_functions"] > before
    assert db.fcall("slot_78", 0) == 1
    bad = "#!lua name=slot_79\nredis.register_function('SLOT_78', function() end)"
    expect_error(lambda: db.function_load(bad, replace=True), "already exists")
    assert db.fcall("slot_79", 0) == 3
    saved = db.function_dump()
    db.function_delete("slot_79")
    expect_error(lambda: db.fcall("slot_79", 0), "not found")
    assert db.fcall("slot_78", 0) == 2
    db.execute_command("FUNCTION", "RESTORE", saved, "FLUSH")
    assert db.info("memory")["used_memory_vm_functions"] == 0
    assert db.fcall("slot_79", 0) == 1
    db.function_flush()
    assert db.info("memory")["used_memory_vm_functions"] == 0


def check_sandbox(db):
    assert db.eval("return loadstring('return ARGV[1]')()", 0, "text") == b"text"
    assert db.eval("local ok, err = pcall(function() return not_defined end); return type(err)", 0) == b"string"
    expect_error(lambda: db.eval("error({err='ERR table error'})", 0), "table error script:")
    expect_error(lambda: db.eval("error('simple string error')", 0), "user_script:1: simple string error script:")
    assert db.eval("return loadstring(string.dump(function() end)) == nil", 0) == 1
    expect_error(lambda: db.eval("return loadstring('return io.open')()", 0), "nonexistent")
    expect_error(lambda: db.eval("local _,t=pairs(os); t.clock=nil", 0), "readonly")
    assert db.eval("local n=0; for _ in pairs(os) do n=n+1 end; return n", 0) == 1
    assert db.eval("local t={}; for i=1,7999 do t[i]=i end; return redis.call('lpush', KEYS[1], unpack(t))", 1, "long") == 7999
    assert db.lpop("long") == b"7999"
    db.delete("long")
    db.config_set("min-replicas-to-write", 1)
    try:
        assert db.eval("return redis.call('get',KEYS[1])", 1, "missing") is None
        expect_error(lambda: db.eval("return redis.call('set','refused','1')", 0), "replicas")
        assert db.get("refused") is None
    finally:
        db.config_set("min-replicas-to-write", 0)


def kill_while_running(rp, control):
    control.function_load(("#!lua name=Timing\nredis.register_function('timed', function() " + LOOP + " end)").encode())
    # Once a script has written, only the server deadline can end the loop.
    # Keep the socket open for that deadline in either admission profile.
    timeout_ms = int(control.config_get("rivet-script-timeout-ms")["rivet-script-timeout-ms"])
    with client(rp, timeout=timeout_ms / 1000 + 4) as worker, ThreadPoolExecutor(1) as pool:
        assert worker.ping()
        for family, command, wrote in [
            ("SCRIPT", ("EVAL", LOOP, 0), False),
            ("FUNCTION", ("FCALL", "timed", 0), False),
            ("SCRIPT", ("EVAL", "redis.call('SET','marker','written'); " + LOOP, 0), True),
        ]:
            future = pool.submit(worker.execute_command, *command)
            while not future.done():
                state = control.execute_command("FUNCTION", "STATS")[b"running_script"]
                if state:
                    break
            assert not future.done()
            if wrote:
                time.sleep(0.005)
                expect_error(lambda: control.execute_command(family, "KILL"), "write")
                expect_error(future.result, "time limit")
                assert control.get("marker") == b"written"
            else:
                assert control.execute_command(family, "KILL") == b"OK"
                expect_error(future.result, "killed")


def check(server, reference, root, journal):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}")
    if journal:
        env.update(RIVET_JOURNAL=str(root / "functions.rvlog"), RIVET_FSYNC="always")
    else:
        env.update(RIVET_SNAPSHOT=str(root / "functions.rvdb"), RIVET_SNAPSHOT_SECONDS="600")
    @contextmanager
    def start():
        with process(server, [], env, root / "functions.log") as child:
            wait_for_port(rp, [child])
            yield child
    with start() as child, client(rp) as db, client(rp, 15) as other:
        wait_for(db.ping, [child])
        check_catalog(db)
        check_sandbox(db)
        rivet_dump = exercise(db)
        if reference:
            with client(reference) as ref:
                redis_dump = exercise(ref)
                for target, payload in [(db, redis_dump), (ref, rivet_dump)]:
                    target.execute_command("FUNCTION", "RESTORE", payload, "FLUSH")
                    assert target.fcall_ro("lookup", 1, "fixture", "arg") == [b"\xff\0", b"arg"]
        choose = "redis.call('SELECT',ARGV[1]); return redis.call('SET',KEYS[1],ARGV[2])"
        assert db.eval(choose, 1, "lua:db", 15, "cross") == b"OK"
        assert db.get("lua:db") is None and other.get("lua:db") == b"cross"
        assert db.eval_ro("redis.call('SELECT',ARGV[1]); return redis.call('GET',KEYS[1])", 1, "lua:db", 15) == b"cross"
        expect_error(lambda: db.eval(choose, 1, "lua:internal", 16, "hidden"), "out of range")
        db.execute_command("MULTI", "ROLLBACK")
        db.execute_command("EVAL", choose, 1, "lua:db", 15, "discard")
        db.execute_command("EVAL", "return redis.error_reply('rollback')", 0)
        expect_error(lambda: db.execute_command("EXEC"), "rollback")
        assert other.get("lua:db") == b"cross"
        time.sleep(0.12)
        assert db.fcall("cached_call", 0) == b"PONG"
        expect_error(lambda: db.execute_command("SELECT", 16))
        assert b"db16" not in db.info("keyspace") and "db16" not in db.info("keyspace")
        other.set("fixture", "other")
        assert other.fcall_ro("lookup", 1, "fixture", "argument") == [b"other", b"argument"]
        db.execute_command("MULTI", "ROLLBACK")
        db.execute_command("FCALL", "store", 1, "discarded", "value")
        db.execute_command("EVAL_RO", "return redis.error_reply('rollback')", 0)
        expect_error(lambda: db.execute_command("EXEC"), "rollback")
        assert db.get("discarded") is None
        kill_while_running(rp, db)
        db.eval("redis.call('set','selective','durable'); redis.set_repl(redis.REPL_NONE); redis.call('set','selective','live')", 0)
        assert db.get("selective") == b"live"
        if not journal:
            assert db.save()
        child.kill()
        child.wait(5)
    with start() as child, client(rp) as db:
        wait_for(db.ping, [child])
        with client(rp, 15) as other:
            assert other.get("lua:db") == b"cross"
        assert db.get("lua:db") is None
        assert db.get("selective") == (b"durable" if journal else b"live")
        assert db.info("memory")["used_memory_vm_functions"] == 0
        assert db.get("discarded") is None
        assert db.fcall_ro("lookup", 1, "fixture", "recovered") == [b"\xff\0", b"recovered"]
        assert db.execute_command("FUNCTION", "STATS")[b"engines"][b"LUA"][b"libraries_count"] == 2
        db.execute_command("FUNCTION", "FLUSH")
        if not journal:
            assert db.save()
        child.kill()
        child.wait(5)
    with start() as child, client(rp) as db:
        wait_for(db.ping, [child])
        assert db.execute_command("FUNCTION", "LIST") == []


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--disposable-redis-port", type=int, help="Function libraries on this reference server will be flushed.")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        for journal in (True, False):
            check(args.server.resolve(), args.disposable_redis_port, Path(tmp), journal)
    print("Function commands, read-only scripts, cancellation and recovery passed.")
