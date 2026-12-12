"""Exercise isolated tenant data, limits and restart across RESP and both versions of RVT."""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from verify_network import port, process, wait_for
from verify_native_topology import Client as Typed, auth, batch, blob as payload, item
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"bindings"/"python"))
from rivet import Client as Native


def client(rp,user,secret,db=0):
    return redis.Redis(host="127.0.0.1",port=rp,username=user,password=secret,db=db,protocol=3,
                       socket_connect_timeout=2,socket_timeout=2,retry=Retry(NoBackoff(),0),
                       driver_info=None,single_connection_client=True)


def error(action,text):
    try: action()
    except (redis.ResponseError,redis.AuthenticationError) as exc: assert text.lower() in str(exc).lower(),str(exc)
    else: raise AssertionError("expected failure")


def check(server,root):
    rp,np=port(),port()
    while rp==np:np=port()
    (root/"primary.acl").write_text("user default on >primary ~* &* +@all\n",encoding="ascii")
    defs=[]
    for name,memory,rate,connections in [("east",131072,1000,4),("west",524288,1000,4),("batch",131072,4,2)]:
        acl=f"{name}.acl";(root/acl).write_text(f"user default off\nuser app on >{name}-secret ~* &* +@all\n",encoding="ascii")
        defs.append(dict(name=name,directory=name,acl_file=acl,memory_bytes=memory,ops_per_second=rate,max_connections=connections))
    manifest=root/"tenants.json";manifest.write_text(json.dumps({"tenants":defs}),encoding="ascii")
    env=dict(os.environ,RIVET_REDIS_BIND=f"127.0.0.1:{rp}",RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
             RIVET_ACL_FILE=str(root/"primary.acl"),RIVET_TENANTS_FILE=str(manifest),RIVET_FSYNC="always")
    def start():
        return process(server,[],env,root/"server.log")
    with start() as child:
        with redis.Redis(port=rp,username="default",password="primary") as probe: wait_for(probe.ping,[child])
        with client(rp,"default","primary") as primary, client(rp,"east/app","east-secret") as east, client(rp,"west/app","west-secret") as west:
            assert primary.ping() and east.ping() and west.ping()
            primary.set("same","root");east.set("same","east");west.set("same","west")
            for db,value in [(primary,b"root"),(east,b"east"),(west,b"west")]: assert db.get("same")==value
            assert east.execute_command("ACL","WHOAMI")==b"app"
            error(lambda:east.execute_command("AUTH","west/app","west-secret"),"tenant selection")
            error(lambda:client(rp,"west/app","east-secret"),"username-password")
            error(lambda:client(rp,"missing/app","west-secret"),"username-password")
            with client(rp,"east/app","east-secret",db=15) as other:
                other.set("same","inside-east-15");assert east.get("same")==b"east"
            with east.pubsub() as sub:
                sub.subscribe("same");assert sub.get_message(timeout=2)["type"]=="subscribe"
                assert west.publish("same","outside")==0
                assert east.publish("same","inside")==1
                assert sub.get_message(timeout=2)["data"]==b"inside"
            source="#!lua name=pricing\nredis.register_function('rate',function() return 17 end)"
            assert east.function_load(source)==b"pricing"
            assert east.fcall("rate",0)==17
            error(lambda:west.fcall("rate",0),"not found")
            error(lambda:primary.fcall("rate",0),"not found")
            with Native.connect(port=np) as native:
                assert native.call(45,"west/app","west-secret")=="OK"
                assert native.call(2,"same")==b"west"
            with Typed(np) as typed:
                assert typed.request(auth(1, b"east-secret", b"east/app")) == (b"", [])
                assert typed.request(batch(2, 0, item(1, b"same")))[1][0][2] == b"east"
                assert typed.request(batch(3, 0, item(2, b"typed", payload(b"private"))))[1][0][1] == 2
                assert east.get("typed") == b"private"
                assert primary.get("typed") is None and west.get("typed") is None
                assert typed.request(auth(4, b"west-secret", b"west/app")) == (b"", (0xffffffff, 10))
            blob=b"x"*150000
            error(lambda:east.set("large",blob),"memory")
            assert east.get("large") is None
            assert west.set("large",blob) and west.strlen("large")==len(blob)
            error(lambda:east.config_set("maxmemory",0),"tenant")
            error(lambda:east.config_set("maxmemory",1000000),"tenant")
            assert east.config_get("maxmemory")["maxmemory"]=="131072"
            east.save();west.save()
        with client(rp,"batch/app","batch-secret") as first, Native.connect(port=np) as second:
            assert second.call(45,"batch/app","batch-secret")=="OK"
            error(lambda:client(rp,"batch/app","batch-secret"),"connection quota")
            time.sleep(1.05)
            assert first.ping() and second.call(1)=="PONG"
            assert first.ping() and second.call(1)=="PONG"
            error(first.ping,"operations-per-second")
            time.sleep(0.3);assert first.ping()
        with client(rp,"batch/app","batch-secret") as available:
            time.sleep(1.05)
            error(lambda:available.eval("for i=1,12 do redis.call('PING') end return 1",0),"operations-per-second")
        with Typed(np) as typed:
            time.sleep(1.05)
            assert typed.request(auth(1, b"batch-secret", b"batch/app")) == (b"", [])
            write = item(2, b"too-many", payload(b"rejected"))
            assert typed.request(batch(2, 0, *([write] * 5))) == (b"", (0xffffffff, 8))
            assert typed.request(batch(3, 0, item(1, b"too-many")))[1] == [(0, 0, None)]
        child.kill();child.wait(5)
    with start() as child:
        with redis.Redis(port=rp,username="default",password="primary") as probe:wait_for(probe.ping,[child])
        with client(rp,"east/app","east-secret") as east, client(rp,"west/app","west-secret") as west:
            assert east.get("same")==b"east" and west.get("same")==b"west"
            assert east.fcall("rate",0)==17 and west.strlen("large")==150000 and east.get("large") is None
            assert west.execute_command("FUNCTION","LIST")==[]
            assert east.get("typed") == b"private" and west.get("typed") is None
            east.flushall();assert west.get("same")==b"west"
    for tenant in ("east","west"):
        assert (root/tenant/"data.rvt").is_file() and (root/tenant/"effects.rvlog").is_file()
        assert (root/tenant/"audit.jsonl").is_file()
    defs[1]["directory"]=defs[0]["directory"]
    manifest.write_text(json.dumps({"tenants":defs}),encoding="ascii")
    invalid=subprocess.run([str(server)],env=env,capture_output=True,timeout=8)
    assert invalid.returncode!=0 and b"distinct" in invalid.stderr


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--server",required=True,type=Path);args=parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:check(args.server.resolve(),Path(tmp))
    print("Tenant isolation, RESP/RVT quotas, Lua, Pub/Sub and durable recovery passed.")
