"""Verify user permissions, live revocation, password persistence and administrator auditing."""
import argparse
import hashlib
import json
import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from verify_network import port, process, wait_for
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"bindings"/"python"))
from rivet import Client as Native, ServerError


def conn(endpoint, name=None, pwd=None, protocol=3):
    return redis.Redis(host="127.0.0.1", port=endpoint, protocol=protocol, username=name, password=pwd,
                       socket_connect_timeout=2, socket_timeout=3, retry=Retry(NoBackoff(), 0))


def denied(command):
    try:
        command()
    except (redis.ResponseError, redis.AuthenticationError) as error:
        return str(error)
    raise AssertionError("operation unexpectedly succeeded")

def supported(db,verb):
    connection=db.connection_pool.get_connection()
    try:
        connection.send_command("COMMAND","INFO",verb)
        return connection.read_response()[0] is not None
    finally:
        db.connection_pool.release(connection)


def common(admin, endpoint):
    name, pwd = "inventory_fixture", "sample-fixture-pass"
    cmd = admin.execute_command
    cmd("ACL", "SETUSER", name, "reset", "on", ">" + pwd, "+@read", "+ping", "+client|setinfo", "+acl|whoami",
        "+set", "+mset", "+publish", "+psubscribe", "+subscribe", "+multi", "+exec", "+eval_ro",
        "~room:*", "&feed:*", "(+get ~zone:*)")
    admin.set("zone:sample", "secondary")
    with conn(endpoint, name, pwd) as u:
        assert u.ping() and u.execute_command("ACL", "WHOAMI") == name.encode()
        assert u.set("room:a", b"raw") and u.get("room:a") == b"raw"
        assert u.get("zone:sample") == b"secondary"
        denied(lambda: u.set("zone:sample", "no"))
        denied(lambda: u.mget("room:a", "outside"))
        denied(lambda: u.mset({"room:a": "wrong", "outside": "no"}))
        assert u.get("room:a") == b"raw" and admin.get("outside") is None
        denied(lambda: u.execute_command("ACL", "LIST"))
        denied(lambda: u.publish("other", "text"))
        assert u.publish("feed:one", "text") == 0
        assert u.eval_ro("return redis.acl_check_cmd('get',ARGV[1])", 0, "outside") is None
        assert u.eval_ro("return redis.acl_check_cmd('get',ARGV[1])", 0, "room:a") == 1
        denied(lambda: u.eval_ro("return redis.call('get',ARGV[1])", 0, "outside"))
        assert b"err" in u.eval_ro("local v=redis.pcall('get',ARGV[1]); return v.err and 'error' or 'ok'", 0, "outside")
        denied(lambda: cmd("ACL", "SETUSER", name, "-get", "+missingfixturecommand"))
        assert u.get("room:a") == b"raw"
        assert cmd("ACL", "DRYRUN", name, "GET", "room:a") == b"OK"
        assert b"no permissions" in cmd("ACL", "DRYRUN", name, "GET", "outside")
        assert b"get" in cmd("ACL", "CAT", "read")
        assert len(cmd("ACL", "GENPASS", 128)) == 32
        info = cmd("ACL", "GETUSER", name)
        assert hashlib.sha256(pwd.encode()).hexdigest().encode() in info[b"passwords"]
        assert info[b"selectors"] and b"on" in info[b"flags"]
        cmd("ACL","SETUSER",name,"resetkeys","%R~input:*","%W~output:*")
        assert u.set("output:x","ok")
        denied(lambda:u.get("output:x"))
        denied(lambda:u.set("input:x","no"))
        assert u.get("input:x") is None
    return name,pwd


def scenarios(server, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    acl, audit = root / "users.acl", root / "events.jsonl"
    acl.write_text("user default on >local-admin-secret ~* &* +@all\n", encoding="ascii")
    env = dict(os.environ,RIVET_REDIS_BIND=f"127.0.0.1:{rp}",RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_ACL_FILE=str(acl),RIVET_AUDIT_LOG=str(audit))
    def start():return process(server,[],env,root/"server.log")
    with start() as child, conn(rp,"default","local-admin-secret") as admin:
        wait_for(admin.ping,[child])
        name,pwd=common(admin,rp)
        cmd=admin.execute_command
        cmd("ACL","SETUSER",name,"resetkeys","~room:*","+fcall_ro","+rvcas","+function|stats","+blpop","+rvget","+rvrev")
        cmd("ACL","SETUSER",name,"+ssubscribe","+spublish","+pubsub|shardnumsub","+dump","+restore","+sort","+sort_ro","+hsetex")
        cmd("FUNCTION","LOAD","#!lua name=fixture\nredis.register_function{function_name='lookup',flags={'no-writes'},callback=function(keys,args) return redis.call('get',args[1]) end}")
        with conn(rp,name,pwd) as u, conn(rp,name,pwd) as blocking:
            with Native.connect(port=np) as native:
                assert native.call(45,name,pwd)=="OK"
                assert native.call(2,"room:a")==b"raw"
                try: native.call(2,"outside")
                except ServerError as e: assert "NOPERM" in str(e)
                else: raise AssertionError("native permissions were not enforced")
            denied(lambda:u.fcall_ro("lookup",0,"outside"))
            assert u.fcall_ro("lookup",0,"room:a")==b"raw"
            assert "permissions" in denied(lambda:u.execute_command("SCRIPT","KILL"))
            assert "permissions" in denied(lambda:u.execute_command("FUNCTION","KILL"))
            assert u.execute_command("FUNCTION","STATS")[b"running_script"] is None
            assert u.execute_command("SPUBLISH","feed:a","ok")==0
            assert "permissions" in denied(lambda:u.execute_command("SPUBLISH","other","bad"))
            assert "permissions" in denied(lambda:u.execute_command("PUBSUB","SHARDNUMSUB","other"))
            assert "permissions" in denied(lambda:u.execute_command("DUMP","outside"))
            assert "permissions" in denied(lambda:u.execute_command("RESTORE","outside",0,b"sample"))
            assert "permissions" in denied(lambda:u.execute_command("HSETEX","outside","FIELDS",1,"field","value"))
            admin.rpush("room:items","1")
            assert u.execute_command("SORT_RO","room:items")==[b"1"]
            assert "permissions" in denied(lambda:u.execute_command("SORT_RO","room:items","GET","outside:*"))
            assert "permissions" in denied(lambda:u.execute_command("SORT","room:items","STORE","outside"))
            assert "permissions" in denied(lambda:u.execute_command("RVVALIDATE","invalid","room:a",0,"outside",0))
            optional=[("MEMORY",("USAGE","outside")),("OBJECT",("ENCODING","outside")),
                      ("RVHOTKEYS",(1,)),("RVBIGKEYS",(1,)),("RVELEMREV",("outside","member")),
                      ("RVELEMSNAPSHOT",("outside",)),("RVELEMCHANGES",("outside","invalid",0,1))]
            for verb,arguments in optional:
                if supported(admin,verb):
                    cmd("ACL","SETUSER",name,"+"+verb.lower())
                    assert "permissions" in denied(lambda:u.execute_command(verb,*arguments))
            if supported(admin,"BGSAVE"):
                assert "permissions" in denied(lambda:u.execute_command("BGSAVE"))
            epoch,rev,_=cmd("RVGET","room:a")
            assert "permissions" in denied(lambda:u.execute_command("RVCAS",epoch,1,"room:a",rev,"GET","outside"))
            assert u.execute_command("RVCAS",epoch,1,"room:a",rev,"GET","room:a")==b"raw"
            assert "permissions" in denied(lambda:u.execute_command("RVCAS",epoch,1,"outside",0,"GET","room:a"))
            with u.client() as tx:
                tx.execute_command("MULTI")
                tx.execute_command("GET","room:a")
                cmd("ACL","SETUSER",name,"-get")
                denied(lambda:tx.execute_command("EXEC"))
                cmd("ACL","SETUSER",name,"+get")
            with ThreadPoolExecutor(1) as pool:
                pending=pool.submit(blocking.blpop,"room:queue",2)
                wait_for(lambda:admin.info("clients")["blocked_clients"]==1)
                cmd("ACL","SETUSER",name,"-blpop")
                admin.rpush("room:queue","untouched")
                try: pending.result(3)
                except (redis.ConnectionError,redis.ResponseError): pass
                assert admin.lrange("room:queue",0,-1)==[b"untouched"]
            with u.pubsub() as ps:
                ps.subscribe("feed:one");assert ps.get_message(timeout=2)["type"]=="subscribe"
                cmd("ACL","SETUSER",name,"resetchannels","&next:*")
                assert admin.publish("feed:one","private")==0
            denied(lambda:u.execute_command("RVSNAPSHOT"))
        log=cmd("ACL","LOG",100)
        assert {e[b"reason"] for e in log}>={b"command",b"key",b"channel"}
        assert any(e[b"context"]==b"lua" for e in log)
        assert cmd("ACL","SAVE")==b"OK"
        saved=acl.read_bytes();assert pwd.encode() not in saved and b"local-admin-secret" not in saved
        acl.write_bytes(saved+b"invalid rule\n");denied(lambda:cmd("ACL","LOAD"));acl.write_bytes(saved)
        assert cmd("ACL","LOAD")==b"OK"
        rows=[json.loads(line) for line in audit.read_text().splitlines()]
        assert any(row["command"]=="acl|setuser" and row["user"]=="default" for row in rows)
        assert pwd not in audit.read_text() and "local-admin-secret" not in audit.read_text()
        child.kill();child.wait(5)
    with start() as child,conn(rp,name,pwd) as u,conn(rp,"default","local-admin-secret") as admin:
        wait_for(u.ping,[child])
        assert u.execute_command("ACL","WHOAMI")==name.encode()
        denied(lambda:u.get("outside"))
        assert admin.execute_command("ACL","DELUSER",name)==1
        denied(lambda:conn(rp,name,pwd).ping())


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server",type=Path,required=True)
    parser.add_argument("--disposable-redis-port",type=int)
    args=parser.parse_args()
    if args.disposable_redis_port:
        with conn(args.disposable_redis_port) as ref:
            common(ref,args.disposable_redis_port)
            ref.execute_command("ACL","DELUSER","inventory_fixture")
    with tempfile.TemporaryDirectory() as tmp: scenarios(args.server.resolve(),Path(tmp))
    print("ACL rules, selectors, nested calls, revocation, audit and restart checks passed.")
