"""Compare vector storage and nearest-neighbor results with a private Redis reference."""
import argparse
import math
import os
from pathlib import Path
import random
import secrets
import struct
import tempfile

import redis
from verify_network import port, process, wait_for
from verify_sorted import connection
from verify_series import SeriesDatabase, copy


def close(left,right):
    if isinstance(left,dict) and isinstance(right,dict):
        return left.keys()==right.keys() and all(close(left[k],right[k]) for k in left)
    if isinstance(left,list) and isinstance(right,list):
        return len(left)==len(right) and all(close(a,b) for a,b in zip(left,right))
    if left==right:return True
    try:return math.isclose(float(left),float(right),rel_tol=2e-5,abs_tol=1e-6)
    except (TypeError,ValueError):return False


def exercise(local,ref,key,db,protocol):
    rng=random.Random(421)
    checks=0
    recent=tuple(map(int,ref.info("server")["redis_version"].split(".")[:2]))>=(8,4)
    with connection(redis.Redis(connection_pool=local.connection_pool)) as a,connection(ref) as b:
        def check(*args):
            nonlocal checks
            x,y=a(*args),b(*args)
            if args[0]=="VLINKS" and x is not None and y is not None:
                def links(rows):
                    return [dict(zip(i[::2],i[1::2])) if isinstance(i,list) else i for i in rows]
                x,y=links(x),links(y)
            assert close(x,y),(args,x,y)
            checks+=1
            return x
        for mode in ["NOQUANT","Q8","BIN"]:
            local.delete(key);ref.delete(key)
            for cmd,args in [("VCARD",[]),("VDIM",[]),("VGETATTR",["?"]),("VRANDMEMBER",[3]),("VEMB",["?"]),("VSIM",["ELE","?"])]:
                check(cmd,key,*args)
            samples=[]
            for i in range(64):
                values=[rng.uniform(-2,2) for _ in range(24)]
                samples.append(values)
                data=struct.pack("<24f",*values)
                check("VADD",key,"FP32",data,f"m{i:03d}",mode,"M",8,"EF",61,"SETATTR",'{"group":%d,"visible":true}'%(i%4))
            check("VDIM",key);check("VCARD",key)
            if recent:
                check("VRANGE",key,"[m005","(m015",6)
                check("VISMEMBER",key,"m002")
            for member in ["m003","m025","m041"]:
                check("VEMB",key,member)
                check("VEMB",key,member,"RAW")
                check("VGETATTR",key,member)
                if mode!="BIN":
                    check("VSIM",key,"ELE",member,"COUNT",12,"WITHSCORES","WITHATTRIBS","TRUTH")
                    check("VSIM",key,"ELE",member,"COUNT",6,"FILTER",".group in [1,2] and .visible","WITHSCORES","TRUTH")
                else:
                    x=a("VSIM",key,"ELE",member,"COUNT",1,"WITHSCORES","TRUTH")
                    y=b("VSIM",key,"ELE",member,"COUNT",1,"WITHSCORES","TRUTH")
                    assert close(x,y),(x,y)
            check("VSETATTR",key,"m005","")
            check("VREM",key,"m005")
            check("VGETATTR",key,"m005")
            check("VADD",key,"VALUES",24,*samples[4],"m001",mode,"M",8)
            check("VEMB",key,"m001","RAW")
            assert local.restore(key,60000,ref.dump(key),replace=True)
            for member in ["m005","m001","m003"]:
                check("VLINKS",key,member,"WITHSCORES")
            assert ref.restore(key,60000,local.dump(key),replace=True)
            check("VLINKS",key,"m003","WITHSCORES")
            src=SeriesDatabase(redis.Redis(port=ref.connection_pool.connection_kwargs["port"],db=db,protocol=2),key)
            dst=SeriesDatabase(redis.Redis(port=local.connection_pool.connection_kwargs["port"],db=db,protocol=2),key)
            local.delete(key)
            assert copy(src,dst)==1 and copy(src,dst)==0
            ref.delete(key)
            assert copy(dst,src)==1 and copy(dst,src)==0
        local.delete(key);ref.delete(key)
        check("VADD",key,"REDUCE",2,"VALUES",4,1,-2,3,-4,"a","NOQUANT")
        check("VEMB",key,"a")
        check("VADD",key,"REDUCE",2,"VALUES",4,0,1,2,3,"b","NOQUANT")
        check("VSIM",key,"ELE","a","WITHSCORES","TRUTH")
        check("VSETATTR",key,"a",'{"group":2}')
        assert ref.restore(key,60000,local.dump(key),replace=True)
        assert local.restore(key,60000,ref.dump(key),replace=True)
        check("VEMB",key,"a","RAW")
        ref.delete(key)
    return checks


def recall(client):
    rng=random.Random(83)
    key=b"recall"
    for i in range(800):
        row=struct.pack("<16f",*(rng.gauss(0,1) for _ in range(16)))
        client.execute_command("VADD",key,"FP32",row,str(i),"M",8)
    hits=0
    for i in range(24):
        data=struct.pack("<16f",*(rng.gauss(0,1) for _ in range(16)))
        cmd=["VSIM",key,"FP32",data,"COUNT",10]
        approx=client.execute_command(*cmd,"EF",45)
        exact=client.execute_command(*cmd,"TRUTH")
        hits+=len(set(approx)&set(exact))
    assert hits>=216,hits
    return hits


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server",type=Path,required=True)
    parser.add_argument("--reference-port",type=int,required=True)
    parser.add_argument("--db",type=int,default=10)
    args=parser.parse_args()
    key=b"rivet-vector-"+secrets.token_hex(10).encode()
    with tempfile.TemporaryDirectory() as work:
        rp,np=port(),port()
        while np==rp:np=port()
        env=dict(os.environ,RIVET_REDIS_BIND=f"127.0.0.1:{rp}",RIVET_NATIVE_BIND=f"127.0.0.1:{np}",RIVET_SNAPSHOT=str(Path(work)/"snap"))
        total=0
        client=redis.Redis(port=rp,db=args.db,protocol=2)
        with process(args.server.resolve(),[],env,Path(work)/"first.log") as proc:
            wait_for(client.ping,[proc])
            for p in [2,3]:
                total+=exercise(redis.Redis(port=rp,db=args.db,protocol=p),redis.Redis(port=args.reference_port,db=args.db,protocol=p),key,args.db,p)
            hits=recall(client)
            assert client.save()
        with process(args.server.resolve(),[],env,Path(work)/"second.log") as proc:
            wait_for(client.ping,[proc])
            assert client.execute_command("VGETATTR",key,"a")==b'{"group":2}'
            assert client.execute_command("VCARD",b"recall")==800
        print(f"{total} vector replies matched. HNSW returned {hits}/240 exact neighbors. RDB, migration and snapshot checks passed.")


if __name__=="__main__":
    main()
