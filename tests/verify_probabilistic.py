"""Exercise probabilistic data structures against a private Redis module reference."""
import argparse
import os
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
            assert local.save()
        with process(args.server.resolve(),[],env,Path(tmp)/"restart.log") as proc:
            wait_for(local.ping,[proc])
            assert local.execute_command("BF.EXISTS",key,"persisted")
            assert local.pttl(key)>0
    print(f"{n} probabilistic command replies matched. Both object transfers and restart passed.")


if __name__=="__main__":
    main()
