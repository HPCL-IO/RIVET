"""Verify Linux descriptor handoff with concurrent clients and candidate rollback."""
import argparse
import contextlib
import json
import os
import shlex
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path


def companion(server, name):
    directory = os.environ.get("RIVET_BIN_DIR")
    base = Path(directory) if directory else Path(server).resolve().parent
    path = base / (name + Path(server).suffix)
    if not path.is_file():
        raise SystemExit(f"{path} is missing; build it with cargo build -p {name} or set RIVET_BIN_DIR")
    return path


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def reply(stream):
    tag = stream.read(1)
    line = stream.readline().removesuffix(b"\r\n")
    if tag == b"+":
        return line
    if tag == b"-":
        raise RuntimeError(line.decode(errors="replace"))
    if tag == b":":
        return int(line)
    if tag == b"$":
        size = int(line)
        if size == -1:
            return None
        data = stream.read(size)
        assert stream.read(2) == b"\r\n"
        return data
    if tag == b"*":
        return [reply(stream) for _ in range(int(line))]
    raise ValueError(f"invalid response {tag!r}")


def frame(*args):
    args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    frame = [b"*%d\r\n" % len(args)]
    for value in args:
        frame.extend([b"$%d\r\n" % len(value), value, b"\r\n"])
    return b"".join(frame)


def send(sock, stream, *args):
    sock.sendall(frame(*args))
    return reply(stream)


def check(server, root, mtls=False):
    control = root / "admin.sock"
    rp, np = port(), port()
    while rp == np:
        np = port()
    secret = root / "store.key"
    secret.write_bytes(os.urandom(32))
    runtime=root/"run"
    runtime.mkdir()
    manifest = root / "tenants.json"
    (root / "east.acl").write_text("user default off\nuser app on >east-secret ~* &* +@all\n")
    manifest.write_text(json.dumps({"tenants": [dict(name="east", directory="east", acl_file="east.acl",
                               memory_bytes=1048576, ops_per_second=1000, max_connections=4)]}))
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_JOURNAL=str(root / "journal"), RIVET_STORAGE_KEY_FILE=str(secret), RIVET_FSYNC="always",
               RIVET_TENANTS_FILE=str(manifest), TMPDIR=str(runtime))
    runner = [str(companion(server, "rivet-upgrade"))]
    tls = None
    if mtls:
        from verify_tls import generate, tls_context
        generate("openssl",root)
        tls=tls_context(root,"client-a")
        env.update(RIVET_TLS_CERT=str(root/"server-a.crt"),RIVET_TLS_KEY=str(root/"server-a.key"),
                   RIVET_TLS_CLIENT_CA=str(root/"client-ca-a.crt"))
    def connect(address, timeout=12):
        s=socket.create_connection(("127.0.0.1",address), timeout)
        if tls:
            try: return tls.wrap_socket(s,server_hostname="localhost")
            except BaseException: s.close(); raise
        return s
    def command(*args):
        with connect(rp) as s, s.makefile("rb") as stream:
            return send(s, stream, *args)
    def manage(action, *options):
        p = subprocess.run([*runner, action, "--control", str(control), *options], capture_output=True, timeout=45)
        return json.loads(p.stdout)
    def tenant(*args):
        with connect(rp) as s, s.makefile("rb") as stream:
            assert send(s, stream, "AUTH", "east/app", "east-secret") == b"OK"
            return send(s, stream, *args)
    with (root / "service.log").open("w+") as log, contextlib.ExitStack() as sessions:
        proc = subprocess.Popen([*runner, "serve", "--control", str(control), "--binary", str(server), "--drain-ms", "250"],
                                env=env, stdout=log, stderr=log)
        stop, sent, errors, heard = threading.Event(), [], [], []
        def produce():
            try:
                with connect(rp) as s, s.makefile("rb") as stream:
                    assert send(s,stream,"CLIENT","SETNAME","permanent") == b"OK"
                    assert send(s,stream,"CLIENT","NO-EVICT","ON") == b"OK"
                    while not stop.is_set():
                        ids=range(len(sent)+1,len(sent)+9)
                        s.sendall(b"".join(frame("INCR","counter")+frame("PUBLISH","live",n) for n in ids))
                        for n in ids:
                            sent.append(reply(stream))
                            assert sent[-1] == n and reply(stream) == 1
                        time.sleep(.004)
                    assert send(s,stream,"CLIENT","GETNAME") == b"permanent"
                    fields = dict(field.split(b"=", 1) for field in send(s,stream,"CLIENT","INFO").split())
                    assert b"e" in fields[b"flags"]
            except Exception as error:
                errors.append(repr(error))
        def consume(stream):
            try:
                while True:
                    kind, topic, message = reply(stream)
                    assert kind == b"message" and topic == b"live"
                    if message==b"done": return
                    heard.append(int(message))
            except Exception as error:
                errors.append(repr(error))
        worker = threading.Thread(target=produce)
        try:
            end = time.monotonic() + 25
            while True:
                try:
                    if command("PING") == b"PONG":
                        break
                except OSError:
                    if proc.poll() is not None or time.monotonic() > end:
                        raise
                    time.sleep(.03)
            old = manage("status")["pid"]
            assert tenant("EVAL","redis.set_repl(redis.REPL_NONE); return redis.call('SET','memory_only','east')",0) == b"OK"
            assert command("CONFIG","SET","maxmemory","20mb") == b"OK"
            assert command("ACL","SETUSER","transfer","on",">secret","+get","~*") == b"OK"
            sha = command("SCRIPT","LOAD","return 72")
            assert command("EVAL","redis.set_repl(redis.REPL_NONE); return redis.call('SET','memory_only','yes')",0) == b"OK"
            assert command("SET","ttl","v","PX",60000) == b"OK"
            with connect(rp) as s, s.makefile("rb") as stream:
                assert send(s,stream,"MULTI") == b"OK"
                assert not manage("replace","--binary",str(server))["ok"]
                assert manage("status")["pid"] == old
                assert send(s,stream,"DISCARD") == b"OK"
                sid=send(s,stream,"CLIENT","ID")
                private,=runtime.glob("rivet-handoff-*")
                collision=private/f"c-{old:x}-{sid:x}"
                collision.write_bytes(b"reserved")
                assert not manage("replace","--binary",str(server))["ok"]
                assert send(s,stream,"PING") == b"PONG" and collision.read_bytes()==b"reserved"
                collision.unlink()
            candidate = root / "next"
            candidate.write_text("#!/bin/sh\nif [ \"$1\" != --version ]; then sleep .35; fi\nexec " + shlex.quote(str(server)) + ' "$@"\n')
            candidate.chmod(0o700)
            subscriber=sessions.enter_context(connect(rp))
            incoming=sessions.enter_context(subscriber.makefile("rb"))
            assert send(subscriber,incoming,"SUBSCRIBE","live") == [b"subscribe",b"live",1]
            reader=threading.Thread(target=consume,args=(incoming,),daemon=True)
            reader.start()
            native=sessions.enter_context(connect(np))
            native_input=sessions.enter_context(native.makefile("rb"))
            native.sendall(b"RVT\x01")
            def native_ping():
                native.sendall(b"\x01\x00\x00")
                assert native_input.read(1) == b"\x01" and struct.unpack(">I",native_input.read(4))[0] == 4 and native_input.read(4)==b"PONG"
            native_ping()
            east=sessions.enter_context(connect(rp))
            east_input=sessions.enter_context(east.makefile("rb"))
            assert send(east,east_input,"AUTH","east/app","east-secret")==b"OK"
            assert send(east,east_input,"SELECT",4)==b"OK"
            assert send(east,east_input,"SET","location","east-four")==b"OK"
            worker.start()
            while len(sent) < 5 and not errors:
                time.sleep(.01)
            result = manage("replace","--binary",str(candidate))
            assert result["ok"] and result["pid"] != old, result
            assert send(east,east_input,"ACL","WHOAMI")==b"app"
            assert send(east,east_input,"GET","location")==b"east-four" and command("GET","location") is None
            assert manage("status")["relay_processes"] >= 1
            native_ping()
            assert tenant("GET","memory_only") == b"east"
            assert command("GET","memory_only") == b"yes"
            assert 0 < command("PTTL","ttl") <= 60000
            assert command("EVALSHA",sha,0) == 72
            assert command("CONFIG","GET","maxmemory")[-1] == b"20971520"
            with connect(rp) as s, s.makefile("rb") as stream:
                assert send(s,stream,"AUTH","transfer","secret") == b"OK"
                assert send(s,stream,"GET","memory_only") == b"yes"
            with connect(np) as s, s.makefile("rb") as stream:
                s.sendall(b"RVT\x01\x01\x00\x00")
                assert stream.read(1) == b"\x01" and struct.unpack(">I",stream.read(4))[0] == 4 and stream.read(4) == b"PONG"
            bad = root / "incompatible"
            bad.write_text("#!" + sys.executable + "\n" + """import json, os, socket, sys
from pathlib import Path
if sys.argv[1:] == ["--version"]:
    print("rivet-server incompatible")
elif sys.argv[1:] == ["--handoff-version"]:
    print("2")
else:
    directory = Path(os.environ["RIVET_HANDOFF_DIR"])
    pid, clients = json.loads((directory / "sessions").read_text())
    with socket.socket(socket.AF_UNIX) as channel:
        channel.connect(str(directory / f"c-{pid:x}-{clients[0]:x}"))
        assert channel.recv(4)
    sys.exit(4)
""")
            bad.chmod(0o700)
            fallback = manage("replace","--binary",str(bad))
            assert not fallback["ok"] and "restored" in fallback["detail"], fallback
            assert send(east,east_input,"GET","location")==b"east-four"
            assert tenant("GET","memory_only") == b"east"
            stop.set()
            worker.join(10)
            native_ping()
            assert command("PUBLISH","live","done") == 1
            reader.join(10)
            assert not errors and sent == list(range(1,len(sent)+1)), errors
            assert heard == sent and not reader.is_alive()
            assert int(command("GET","counter")) == len(sent)
            assert command("GET","memory_only") == b"yes"
            sessions.close()
            end = time.monotonic() + 10
            while manage("status")["relay_processes"]:
                assert time.monotonic() < end, "retired processes still own closed connections"
                time.sleep(.03)
        except Exception:
            log.flush()
            log.seek(0)
            print(log.read()[-2500:])
            raise
        finally:
            stop.set()
            if worker.is_alive():
                worker.join(10)
            sessions.close()
            proc.terminate()
            proc.wait(30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--mtls", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        check(args.server.resolve(), Path(temporary), args.mtls)
    print("Unix handoff preserved a live pipeline, subscription and RVT session through replacement and rollback")
