"""Verify Linux descriptor handoff with concurrent clients and candidate rollback."""
import argparse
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


def send(sock, stream, *args):
    args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    frame = [b"*%d\r\n" % len(args)]
    for value in args:
        frame.extend([b"$%d\r\n" % len(value), value, b"\r\n"])
    sock.sendall(b"".join(frame))
    return reply(stream)


def check(server, root):
    tool = Path(__file__).resolve().parents[1] / "tools/upgrade.py"
    control = root / "admin.sock"
    rp, np = port(), port()
    while rp == np:
        np = port()
    secret = root / "store.key"
    secret.write_bytes(os.urandom(32))
    manifest = root / "tenants.json"
    (root / "east.acl").write_text("user default off\nuser app on >east-secret ~* &* +@all\n")
    manifest.write_text(json.dumps({"tenants": [dict(name="east", directory="east", acl_file="east.acl",
                               memory_bytes=1048576, ops_per_second=1000, max_connections=4)]}))
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_JOURNAL=str(root / "journal"), RIVET_STORAGE_KEY_FILE=str(secret), RIVET_FSYNC="always",
               RIVET_TENANTS_FILE=str(manifest))
    runner = [sys.executable, str(tool)]
    def command(*args):
        with socket.create_connection(("127.0.0.1",rp), timeout=8) as s, s.makefile("rb") as stream:
            return send(s, stream, *args)
    def manage(action, *options):
        p = subprocess.run([*runner, action, "--control", str(control), *options], capture_output=True, timeout=45)
        return json.loads(p.stdout)
    def tenant(*args):
        with socket.create_connection(("127.0.0.1",rp), timeout=8) as s, s.makefile("rb") as stream:
            assert send(s, stream, "AUTH", "east/app", "east-secret") == b"OK"
            return send(s, stream, *args)
    with (root / "service.log").open("w+") as log:
        proc = subprocess.Popen([*runner, "serve", "--control", str(control), "--binary", str(server), "--drain-ms", "250"],
                                env=env, stdout=log, stderr=log)
        stop, sent, errors = threading.Event(), [], []
        def produce():
            while not stop.is_set():
                try:
                    sent.append(command("INCR", "counter"))
                except Exception as error:
                    errors.append(str(error))
                    return
                time.sleep(.004)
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
            with socket.create_connection(("127.0.0.1",rp), timeout=3) as s, s.makefile("rb") as stream:
                assert send(s,stream,"PING") == b"PONG"
                assert not manage("replace","--binary",str(server))["ok"]
                assert manage("status")["pid"] == old
                assert send(s,stream,"PING") == b"PONG"
            candidate = root / "next"
            candidate.write_text("#!/bin/sh\nif [ \"$1\" != --version ]; then sleep .35; fi\nexec " + shlex.quote(str(server)) + ' "$@"\n')
            candidate.chmod(0o700)
            worker.start()
            while len(sent) < 5 and not errors:
                time.sleep(.01)
            result = manage("replace","--binary",str(candidate))
            assert result["ok"] and result["pid"] != old, result
            assert tenant("GET","memory_only") == b"east"
            assert command("GET","memory_only") == b"yes"
            assert 0 < command("PTTL","ttl") <= 60000
            assert command("EVALSHA",sha,0) == 72
            assert command("CONFIG","GET","maxmemory")[-1] == b"20971520"
            with socket.create_connection(("127.0.0.1",rp),timeout=3) as s, s.makefile("rb") as stream:
                assert send(s,stream,"AUTH","transfer","secret") == b"OK"
                assert send(s,stream,"GET","memory_only") == b"yes"
            with socket.create_connection(("127.0.0.1",np),timeout=4) as s, s.makefile("rb") as stream:
                s.sendall(b"RVT\x01\x01\x00\x00")
                assert stream.read(1) == b"\x01" and struct.unpack(">I",stream.read(4))[0] == 4 and stream.read(4) == b"PONG"
            bad = root / "incompatible"
            bad.write_text('#!/bin/sh\nif [ "$1" = --version ]; then echo "rivet-server incompatible"; else exit 4; fi\n')
            bad.chmod(0o700)
            fallback = manage("replace","--binary",str(bad))
            assert not fallback["ok"] and "restored" in fallback["detail"], fallback
            assert tenant("GET","memory_only") == b"east"
            stop.set()
            worker.join(10)
            assert not errors and sent == list(range(1,len(sent)+1)), errors
            assert int(command("GET","counter")) == len(sent)
            assert command("GET","memory_only") == b"yes"
        except Exception:
            log.flush()
            log.seek(0)
            print(log.read()[-2500:])
            raise
        finally:
            stop.set()
            if worker.is_alive():
                worker.join(10)
            proc.terminate()
            proc.wait(30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        check(args.server.resolve(), Path(temporary))
    print("Unix socket and data handoff, live traffic, session drain and failed-candidate rollback passed")
