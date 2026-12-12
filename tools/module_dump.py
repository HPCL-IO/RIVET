"""Decode typed Redis module fields for logical migration verification."""
from io import BytesIO


def fields(payload):
    stream=BytesIO(payload[:-10])
    def take(n):
        raw=stream.read(n)
        if len(raw)!=n:
            raise ValueError("truncated Redis module object")
        return raw
    def byte():
        return take(1)[0]
    def length(first=None):
        tag=byte() if first is None else first
        if tag<64:return tag
        if tag<128:return (tag-64)*256+byte()
        if tag in (128,129):return int.from_bytes(take(4 if tag==128 else 8),"big")
        raise ValueError("invalid Redis module length")
    def string():
        tag=byte()
        if tag<192:return take(length(tag))
        if tag in (192,193,194):
            return str(int.from_bytes(take(1<<(tag-192)),"little",signed=True)).encode()
        if tag!=195:raise ValueError("unknown Redis module string encoding")
        packed,size=length(),length()
        if size>256*1024*1024:raise ValueError("Redis module string is too large")
        data=take(packed);out=bytearray();i=0
        while i<len(data):
            code=data[i];i+=1
            if code<32:
                end=i+code+1
                if end>len(data):raise ValueError("truncated LZF literal")
                out.extend(data[i:end]);i=end
            else:
                n=code>>5
                if n==7:
                    if i==len(data):raise ValueError("truncated LZF length")
                    n+=data[i];i+=1
                if i==len(data):raise ValueError("truncated LZF back-reference")
                offset=((code&31)<<8)+data[i]+1;i+=1
                if offset>len(out) or len(out)+n+2>size:raise ValueError("invalid LZF back-reference")
                for _ in range(n+2):out.append(out[-offset])
            if len(out)>size:raise ValueError("invalid LZF size")
        if len(out)!=size:raise ValueError("incorrect LZF size")
        return bytes(out)
    if byte()!=7:raise ValueError("expected a Redis module object")
    result=[length()]
    while True:
        tag=length()
        if tag==0:break
        if tag in (1,2):value=length()
        elif tag in (3,4):value=take(4 if tag==3 else 8)
        elif tag==5:value=string()
        else:raise ValueError("unknown Redis module field")
        result.append((tag,value))
    if stream.read(1):raise ValueError("trailing Redis module data")
    return result


def vectors(payload):
    raw=iter(fields(payload))
    module=next(raw)
    def take(tag):
        kind,value=next(raw)
        if kind!=tag:
            raise ValueError("invalid vector set field")
        return value
    dim,count,config,flags=(take(2) for _ in range(4))
    projection=(take(2),take(5)) if flags&1 else None
    nodes={}
    for _ in range(count):
        name=take(5)
        attrs=take(5) if flags&2 else b""
        vector=take(5)
        params=iter(take(2) for _ in range(take(2)))
        node,version=next(params),next(params)
        layers=[]
        for _ in range((version&255)+1):
            n,capacity=next(params),next(params)
            if n>capacity:
                raise ValueError("invalid vector link count")
            layers.append(tuple(sorted(next(params) for _ in range(n))))
            if version>>24:
                next(params)
        norm=next(params)
        if config&255!=1:norm&=0xffffffff
        if next(params,None) is not None or name in nodes:
            raise ValueError("invalid vector set node")
        nodes[name]=node,attrs,vector,tuple(layers),norm
    if next(raw,None) is not None:
        raise ValueError("trailing vector set fields")
    return module,dim,config,projection,nodes
