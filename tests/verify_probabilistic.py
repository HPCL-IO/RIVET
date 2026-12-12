"""Exercise probabilistic data structures against a private Redis module reference."""
import argparse
import os
import math
from pathlib import Path
import random
import secrets
import tempfile

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection
from verify_series import SeriesDatabase, copy


def normalize(v):
    if isinstance(v, list):
        return [normalize(item) for item in v]
    if isinstance(v, dict):
        return {k: normalize(n) for k,n in v.items()}
    if isinstance(v, redis.ResponseError):
        return ("error",)
    return v


def bloom(actual, oracle, key):
    n=0
    def check(*args):
        nonlocal n
        got, want=normalize(actual(*args)),normalize(oracle(*args))
        assert got==want,(args,got,want)
        n+=1
        return got
    rng=random.Random(1212)
    items=[rng.randbytes(13) for _ in range(180)]
    copykey=key+b':copy'
    check("DEL",key,copykey)
    for opts in [[],["NONSCALING"],["EXPANSION",3]]:
        check("BF.CARD",key)
        check("BF.MEXISTS",key,*items[:3])
        check("BF.RESERVE",key,0.08,16,*opts)
        for i in range(0,100,5):
            check("BF.MADD",key,*items[i:i+5])
            check("BF.MEXISTS",key,*items[::9])
        for opt in [[],["CAPACITY"],["SIZE"],["FILTERS"],["ITEMS"],["EXPANSION"]]:
            check("BF.INFO",key,*opt)
        cursor=0
        while True:
            cursor,chunk=check("BF.SCANDUMP",key,cursor)
            if not cursor:
                break
            check("BF.LOADCHUNK",copykey,cursor,chunk)
        check("BF.MEXISTS",copykey,*items)
        check("DEL",key,copykey)
    check("BF.INSERT",key,"CAPACITY",5,"ERROR",0.01,"ITEMS",*items[:9])
    check("BF.INSERT",key,"NOCREATE","ITEMS",*items[1:18])
    check("BF.INFO",key)
    return n


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server",required=True,type=Path)
    p.add_argument("--reference-port",required=True,type=int)
    p.add_argument("--db",type=int,default=10)
    args=p.parse_args()
    key=b'rivet-prob-'+secrets.token_hex(8).encode()
    n=0
    with tempfile.TemporaryDirectory() as tmp:
        rp,np=port(),port()
        while rp==np:np=port()
        env=dict(os.environ,RIVET_REDIS_BIND=f"127.0.0.1:{rp}",RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                 RIVET_SNAPSHOT=str(Path(tmp)/"state.rvt"))
        local=redis.Redis(port=rp,db=args.db,protocol=2)
        with process(args.server.resolve(),[],env,Path(tmp)/"first.log") as proc:
            wait_for(local.ping,[proc])
            for protocol in [2,3]:
                ref=redis.Redis(port=args.reference_port,db=args.db,protocol=protocol)
                local.delete(key)
                with connection(ref) as oracle,connection(redis.Redis(port=rp,db=args.db,protocol=protocol)) as actual:
                    n+=bloom(actual,oracle,key)
                    for suffix,exercise,query in [(b":cf",cuckoo,"CF.COUNT"),(b":top",topk,"TOPK.COUNT"),(b":td",digest,"TDIGEST.RANK")]:
                        sk=key+suffix
                        n+=exercise(actual,oracle,sk)
                        assert local.restore(sk,60000,ref.dump(sk),replace=True)
                        assert actual(query,sk,"1")==oracle(query,sk,"1")
                        assert ref.restore(sk,60000,local.dump(sk),replace=True)
                        src=SeriesDatabase(redis.Redis(port=args.reference_port,db=args.db,protocol=2),sk)
                        dst=SeriesDatabase(local,sk)
                        local.delete(sk)
                        assert copy(src,dst)==1 and copy(src,dst)==0
                        ref.delete(sk)
                        assert copy(dst,src)==1 and copy(dst,src)==0
                        local.delete(sk)
                        ref.delete(sk)
                    m=key+b":cms"
                    n+=countmin(actual,oracle,m)
                    assert local.restore(m,60000,ref.dump(m),replace=True)
                    assert ref.restore(m,60000,local.dump(m),replace=True)
                    assert actual("CMS.QUERY",m,"a","b")==oracle("CMS.QUERY",m,"a","b")
                    src=SeriesDatabase(redis.Redis(port=args.reference_port,db=args.db,protocol=2),m)
                    dst=SeriesDatabase(local,m)
                    local.delete(m)
                    assert copy(src,dst)==1
                    ref.delete(m)
                    assert copy(dst,src)==1
                    local.delete(m)
                    ref.delete(m)
                    assert local.restore(key,60000,ref.dump(key),replace=True)
                    assert actual("BF.SCANDUMP",key,0)==oracle("BF.SCANDUMP",key,0)
                    assert ref.restore(key,60000,local.dump(key),replace=True)
                    assert actual("BF.SCANDUMP",key,1)==oracle("BF.SCANDUMP",key,1)
                src=SeriesDatabase(redis.Redis(port=args.reference_port,db=args.db,protocol=2),key)
                dst=SeriesDatabase(local,key)
                local.delete(key)
                assert copy(src,dst)==1 and copy(src,dst)==0
                ref.delete(key)
                assert copy(dst,src)==1
                ref.delete(key)
            local.execute_command("BF.ADD",key,"persisted")
            local.execute_command("CF.ADD",key+b":p:cf","sample")
            local.execute_command("CMS.INITBYDIM",key+b":p:cms",16,4)
            local.execute_command("CMS.INCRBY",key+b":p:cms","sample",7)
            local.execute_command("TOPK.RESERVE",key+b":p:top",3)
            local.execute_command("TOPK.ADD",key+b":p:top","sample")
            local.execute_command("TDIGEST.CREATE",key+b":p:td")
            local.execute_command("TDIGEST.ADD",key+b":p:td",1,2,3)
            assert local.save()
        with process(args.server.resolve(),[],env,Path(tmp)/"restart.log") as proc:
            wait_for(local.ping,[proc])
            assert local.execute_command("BF.EXISTS",key,"persisted")
            assert local.pttl(key)>0
            assert local.execute_command("CF.COUNT",key+b":p:cf","sample")==1
            assert local.execute_command("CMS.QUERY",key+b":p:cms","sample")==[7]
            assert local.execute_command("TOPK.LIST",key+b":p:top")==[b"sample"]
            assert float(local.execute_command("TDIGEST.QUANTILE",key+b":p:td",.5)[0])==2
    print(f"{n} probabilistic command replies matched. Both object transfers and restart passed.")


def countmin(actual,oracle,key):
    n=0
    def check(*args):
        nonlocal n
        got,want=normalize(actual(*args)),normalize(oracle(*args))
        assert got==want,(args,got,want)
        n+=1
    dest=key+b":dest"
    check("DEL",key,dest)
    for name in [key,dest]:
        check("CMS.INITBYPROB",name,.4,.25)
    check("CMS.INFO",key)
    rng=random.Random(92)
    items=[str(i) for i in range(24)]+["a","b"]
    for _ in range(40):
        check("CMS.INCRBY",key,rng.choice(items),rng.randint(1,3),rng.choice(items),rng.randint(0,4))
        check("CMS.QUERY",key,*items)
    check("CMS.INCRBY",key,"a",-1)
    check("CMS.MERGE",dest,2,key,dest,"WEIGHTS",2,3)
    check("CMS.QUERY",dest,*items)
    check("CMS.MERGE",dest,2,dest,key,"WEIGHTS",1,-1)
    check("CMS.QUERY",dest,*items)
    check("CMS.MERGE",dest,1,key,"WEIGHTS",-1)
    check("CMS.INFO",dest)
    check("CMS.INCRBY",dest,"a",4294967295)
    check("CMS.QUERY",dest,*items)
    check("DEL",dest)
    return n


def checked(actual,oracle,key):
    def compare(cmd,*args):
        got,want=normalize(actual(cmd,*args)),normalize(oracle(cmd,*args))
        assert got==want,(cmd,args,got,want)
        compare.n+=1
        return got
    compare.n=0
    return compare


def cuckoo(actual,oracle,key):
    cmd=checked(actual,oracle,key)
    dest=key+b":copy"
    cmd("DEL",key,dest)
    rng=random.Random(238)
    items=[f"cf{i}" for i in range(80)]+["a","b"]
    for size,expansion in [(2,1),(3,2),(1,0)]:
        cmd("CF.RESERVE",key,16,"BUCKETSIZE",size,"EXPANSION",expansion)
        cmd("CF.SCANDUMP",key,0)
        for i in range(27):
            batch=rng.choices(items,k=4)
            cmd("CF.INSERT" if i%2 else "CF.INSERTNX",key,"ITEMS",*batch)
            cmd("CF.COUNT",key,batch[0])
            cmd("CF.MEXISTS",key,*items)
        for x in items[::4]:
            cmd("CF.DEL",key,x)
        cmd("CF.COMPACT",key)
        cmd("CF.INFO",key)
        cursor=0
        while True:
            cursor,chunk=cmd("CF.SCANDUMP",key,cursor)
            if not cursor:
                break
            cmd("CF.LOADCHUNK",dest,cursor,chunk)
        cmd("CF.MEXISTS",dest,*items)
        cmd("DEL",key,dest)
    cmd("CF.ADDNX",key,"a")
    cmd("CF.ADD",key,"a")
    cmd("CF.COUNT",key,"a")
    return cmd.n


def topk(actual,oracle,key):
    cmd=checked(actual,oracle,key)
    cmd("DEL",key)
    cmd("TOPK.RESERVE",key,6,16,4,1)
    cmd("TOPK.INFO",key)
    items=["a","b","c","d","e","f","g","h","i","j","k","l","m"]
    for x in items:
        cmd("TOPK.ADD",key,x)
        cmd("TOPK.QUERY",key,*items)
    rng=random.Random(362)
    for _ in range(50):
        targets=rng.choices(items,k=2)
        cmd("TOPK.INCRBY",key,targets[0],rng.randint(0,7),targets[1],rng.randint(0,4))
        cmd("TOPK.COUNT",key,*items)
        cmd("TOPK.QUERY",key,*items)
        cmd("TOPK.LIST",key,"WITHCOUNT")
    return cmd.n


def digest(actual,oracle,key):
    checks=0
    def check(cmd,*args):
        nonlocal checks
        def comparable(v):
            if isinstance(v,(float,bytes)):
                try:
                    x=float(v)
                    if math.isnan(x):return "nan"
                    return float(f"{x:.10g}")
                except ValueError:pass
            if isinstance(v,list):return [comparable(x) for x in v]
            return normalize(v)
        a,w=comparable(actual(cmd,*args)),comparable(oracle(cmd,*args))
        if cmd=="TDIGEST.INFO":
            def metadata(reply):
                data=dict(zip(reply[::2],reply[1::2])) if isinstance(reply,list) else dict(reply)
                size=data.pop(b"Memory usage")
                assert size in (data[b"Capacity"]*16+8,data[b"Capacity"]*16+80)
                return data
            a,w=metadata(a),metadata(w)
        assert a==w,(cmd,args,a,w)
        checks+=1
        return a
    dest=key+b":copy"
    check("DEL",key,dest)
    check("TDIGEST.CREATE",key,"COMPRESSION",10)
    check("TDIGEST.INFO",key)
    for x in ["MIN","MAX"]:check("TDIGEST."+x,key)
    for x in ["RANK","REVRANK","BYRANK","BYREVRANK","CDF","QUANTILE"]:check("TDIGEST."+x,key,0,1)
    check("TDIGEST.ADD",key,1,1,3,5,9)
    rng=random.Random(615)
    for i in range(15):
        check("TDIGEST.ADD",key,*[rng.uniform(-100,100) for _ in range(24)])
        check("TDIGEST.INFO",key)
        check("TDIGEST.QUANTILE",key,0,.001,.125,.25,.5,.7,.99,1)
        for x in ["RANK","REVRANK","CDF"]:check("TDIGEST."+x,key,-101,-50.5,0,2,25,100)
        for x in ["BYRANK","BYREVRANK"]:check("TDIGEST."+x,key,0,1,2,3,28,10000)
        check("TDIGEST.TRIMMED_MEAN",key,.15,.76)
        check("TDIGEST.INFO",key)
    check("TDIGEST.MERGE",dest,1,key,"COMPRESSION",19)
    check("TDIGEST.MERGE",dest,2,dest,key,"OVERRIDE")
    check("TDIGEST.QUANTILE",dest,.1,.5,.9)
    check("TDIGEST.RESET",dest)
    check("TDIGEST.INFO",dest)
    check("DEL",dest)
    return checks


if __name__=="__main__":
    main()
