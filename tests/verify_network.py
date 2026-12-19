"""Run the release server and independent clients on private ephemeral ports."""
import argparse
import base64
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor

import redis


def port(kind=socket.SOCK_STREAM):
    with socket.socket(type=kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(check, processes=(), seconds=15):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("child exited before becoming ready")
        try:
            if check():
                return
        except (OSError, redis.ConnectionError):
            pass
        time.sleep(0.05)
    raise RuntimeError("timed out waiting for service")


def wait_for_port(number, processes):
    def accepts():
        with socket.create_connection(("127.0.0.1", number), timeout=1):
            return True
    wait_for(accepts, processes)


def companion(server, name):
    directory = os.environ.get("RIVET_BIN_DIR")
    base = Path(directory) if directory else Path(server).resolve().parent
    path = base / (name + Path(server).suffix)
    if not path.is_file():
        raise SystemExit(f"{path} is missing; build it with cargo build -p {name} or set RIVET_BIN_DIR")
    return path


@contextmanager
def process(exe, args, env, logfile):
    with logfile.open("wb") as log:
        proc = subprocess.Popen([str(exe), *args], env=env, stdout=log, stderr=log)
        try:
            yield proc
        except Exception:
            log.flush()
            print(logfile.read_text(errors="replace")[-4000:])
            raise
        finally:
            if proc.poll() is None:
                if os.name == "nt" and Path(exe).resolve() == Path(sys.executable).resolve():
                    subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
                if proc.poll() is None:
                    proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def test_redis(r, second):
    r.set(b"\x00\xffkey", b"\xff\x00value")
    assert second.get(b"\x00\xffkey") == b"\xff\x00value"
    assert r.set("lock", "A", nx=True, px=2000)
    assert not second.set("lock", "B", nx=True)
    unlock = b'if redis.call("get",KEYS[1]) == ARGV[1] then return redis.call("del",KEYS[1]) else return 0 end'
    sha = r.script_load(unlock)
    assert r.evalsha(sha, 1, "lock", "B") == 0
    assert r.eval(unlock, 1, "lock", "A") == 1
    r.hset("rooms", mapping={b"a": b"\x00", b"b": b"\xff"})
    assert second.hgetall("rooms") == {b"a": b"\x00", b"b": b"\xff"}
    assert r.sadd("nodes", b"x", b"y", b"x") == 2
    assert second.smembers("nodes") == {b"x", b"y"}
    try:
        r.get("rooms")
    except redis.ResponseError as e:
        assert "wrong kind" in str(e)
    else:
        raise AssertionError("wrong type accepted")
    with r.pipeline() as tx:
        tx.watch("cas")
        second.set("cas", "new")
        tx.multi()
        tx.set("cas", "stale")
        try:
            tx.execute()
        except redis.WatchError:
            pass
        else:
            raise AssertionError("stale transaction succeeded")
    with r.pipeline() as tx:
        assert tx.set("cas", b"42").incr("cas").get("cas").execute() == [True, 43, b"43"]
    with r.pubsub() as ps:
        ps.subscribe("room.a")
        ps.psubscribe("room.*")
        assert ps.get_message(timeout=2)["type"] == "subscribe"
        assert ps.get_message(timeout=2)["type"] == "psubscribe"
        assert second.publish("room.a", b"\x00message") == 2
        assert {ps.get_message(timeout=2)["type"], ps.get_message(timeout=2)["type"]} == {"message", "pmessage"}
    r.psetex("soon", 50, b"v")
    with r.pipeline() as tx:
        tx.watch("soon")
        wait_for(lambda: second.pttl("soon") == -2)
        tx.multi()
        tx.set("never", 1)
        try:
            tx.execute()
        except redis.WatchError:
            pass
        else:
            raise AssertionError("expiration did not invalidate WATCH")
    assert r.get("never") is None
    r.set("revoked", 3, px=5000)
    source = """local n=tonumber(ARGV[1]); local old=tonumber(redis.call('GET',KEYS[1]))
if old and old>n then n=old end
local ttl=math.max(tonumber(ARGV[2]),redis.call('PTTL',KEYS[1]))
redis.call('SET',KEYS[1],n,'PX',ttl); return 1"""
    assert r.eval(source, 1, "revoked", 2, 100) == 1
    assert r.get("revoked") == b"3" and r.pttl("revoked") > 100
    r.script_flush()
    assert not any(r.script_exists(sha))


def test_lists(r, second):
    key = b"list"
    assert r.rpush(key, b"a", b"\xff", b"a") == 3
    assert second.lrange(key, -100, -1) == [b"a", b"\xff", b"a"]
    assert r.lpos(key, b"a", rank=-1, count=0) == [2, 0]
    assert r.lrem(key, -1, b"a") == 1
    assert r.lmove(key, key, "RIGHT", "LEFT") == b"\xff"
    assert r.pexpire(key, 120000)
    expiry = r.pexpiretime(key)
    assert r.linsert(key, "AFTER", b"\xff", b"\x00") == 3
    assert r.pexpiretime(key) == expiry
    r.set("not-list", "value")
    try:
        r.lmove(key, "not-list", "LEFT", "RIGHT")
    except redis.ResponseError as error:
        assert "wrong kind" in str(error)
    else:
        raise AssertionError("move to a string succeeded")
    assert r.lrange(key, 0, -1) == [b"\xff", b"\x00", b"a"]
    assert r.execute_command("LMPOP", 2, "empty", key, "RIGHT", "COUNT", 2) == [key, [b"a", b"\x00"]]
    assert r.rpop(key) == b"\xff" and not r.exists(key)
    assert r.blpop("empty", timeout=0.01) is None
    with r.pipeline() as tx:
        assert tx.blpop("empty").rpush("empty", "txn").execute() == [None, 1]
    assert r.lpop("empty") == b"txn"
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(second.blpop, ["one", "two"], 3)
        wait_for(lambda: r.info("clients")["blocked_clients"] == 1)
        next_client = pool.submit(second.blmove, "two", key, 3, "RIGHT", "LEFT")
        wait_for(lambda: r.info("clients")["blocked_clients"] == 2)
        assert r.eval("return redis.call('RPUSH',KEYS[1],'first','last')", 1, "two") == 2
        assert list(first.result(3)) == [b"two", b"first"]
        assert next_client.result(3) == b"last"
    assert r.lrange(key, 0, -1) == [b"last"]


def room_api(node, method, body, key, secret):
    def b64(data):
        return base64.urlsafe_b64encode(data).rstrip(b"=")
    header = b64(b'{"alg":"HS256","typ":"JWT"}')
    now = int(time.time())
    claims = {"iss": key, "sub": "rivet-acceptance", "nbf": now - 5, "exp": now + 180,
              "video": {"roomCreate": True, "roomList": True, "roomAdmin": True, "room": body.get("name", body.get("room", ""))}}
    payload = header + b"." + b64(json.dumps(claims).encode())
    token = (payload + b"." + b64(hmac.digest(secret.encode(), payload, "sha256"))).decode()
    req = urllib.request.Request(f"http://127.0.0.1:{node}/twirp/livekit.RoomService/{method}",
                                 data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def test_livekit(exe, redis_port, password, temp):
    key, secret = "rivet-test", secrets.token_hex(24)
    with ExitStack() as stack:
        nodes, children = [], []
        for i in range(2):
            http, tcp, udp = port(), port(), port(socket.SOCK_DGRAM)
            body = {"port": http, "bind_addresses": ["127.0.0.1"], "keys": {key: secret},
                    "rtc": {"node_ip": "127.0.0.1", "use_external_ip": False, "tcp_port": tcp, "udp_port": udp,
                            "enable_loopback_candidate": True},
                    "redis": {"address": f"127.0.0.1:{redis_port}", "password": password, "db": 2}}
            child = stack.enter_context(process(exe, [], dict(os.environ, LIVEKIT_CONFIG=json.dumps(body)), temp / f"node{i}.log"))
            wait_for(lambda: urllib.request.urlopen(f"http://127.0.0.1:{http}/", timeout=1).status == 200, [child])
            nodes.append(http)
            children.append(child)
        store = redis.Redis(port=redis_port, password=password, db=2)
        wait_for(lambda: store.hlen("nodes") == 2, children)
        name = "rivet-" + secrets.token_hex(5)
        assert room_api(nodes[0], "CreateRoom", {"name": name}, key, secret)["name"] == name
        rooms = room_api(nodes[1], "ListRooms", {"names": [name]}, key, secret)
        assert [r["name"] for r in rooms["rooms"]] == [name]
        room_api(nodes[1], "DeleteRoom", {"room": name}, key, secret)
        wait_for(lambda: not room_api(nodes[0], "ListRooms", {"names": [name]}, key, secret).get("rooms"), children)
        print("LiveKit: two independently registered nodes; create, list and delete across nodes passed")


def verify(server, cli, livekit):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        rp, np = port(), port()
        while rp == np:
            np = port()
        pwd = secrets.token_hex(24)
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_PASSWORD=pwd, RIVET_RING_CAPACITY="16", RIVET_SNAPSHOT=str(root / "db.rvt"))
        def native(*a):
            return subprocess.check_output([str(cli), "--addr", f"127.0.0.1:{np}", *a], env=env).strip()
        def client(protocol, db=0):
            return redis.Redis(port=rp, password=pwd, protocol=protocol, db=db, socket_timeout=3)
        with process(server, [], env, root / "server1.log") as child:
            r, r3 = client(2), client(3)
            wait_for(r.ping, [child])
            try:
                redis.Redis(port=rp, protocol=2).ping()
            except redis.AuthenticationError:
                pass
            else:
                raise AssertionError("unauthenticated Redis command succeeded")
            test_redis(r, r3)
            test_lists(r, r3)
            assert native("LINDEX", "list", "-1") == b"last"
            assert native("ZADD", "board", "3.75", "member") == b"1"
            assert native("ZSCORE", "board", "member") == b"3.75"
            assert r.zrange("board", 0, -1, withscores=True) == [(b"member", 3.75)]
            assert native("SET", "shared", "native") == b"OK" and r.get("shared") == b"native"
            r3.set("shared", "resp3")
            assert native("GET", "shared") == b"resp3"
            epoch, revision, values = r3.execute_command("RVSNAPSHOT")
            assert values[b"shared"] == b"resp3"
            native("SET", "shared", "update")
            assert r3.execute_command("RVCHANGES", epoch, revision, 8) == [[revision+1, b"shared", b"update"]]
            for i in range(20):
                r.set("shared", str(i))
            try:
                r3.execute_command("RVCHANGES", epoch, revision, 8)
            except redis.ResponseError as e:
                assert "LAGGED" in str(e)
            else:
                raise AssertionError("overwritten ring cursor silently resumed")
            r.set("shared", "resp3")
            assert client(3, 1).get("shared") is None
            if livekit:
                test_livekit(livekit, rp, pwd, root)
            r.psetex("will-expire", 75, b"secret")
            assert r.save()
        time.sleep(0.1)
        with process(server, [], env, root / "server2.log") as child:
            r = client(3)
            wait_for(r.ping, [child])
            assert r.get("shared") == b"resp3" and r.get("will-expire") is None
            assert r.hgetall("rooms") == {b"a": b"\x00", b"b": b"\xff"}
            assert r.smembers("nodes") == {b"x", b"y"}
            assert r.lrange("list", 0, -1) == [b"last"]
            try:
                r.execute_command("RVCHANGES", epoch, 0, 8)
            except redis.ResponseError as e:
                assert "epoch changed" in str(e)
            else:
                raise AssertionError("cursor from an earlier process silently resumed")
        print(f"redis-py {redis.__version__}: RESP2/3, binary data, RVT/1 interoperability, transactions, TTL, Lua, Pub/Sub and snapshot restart passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--cli", type=Path, required=True)
    p.add_argument("--livekit", type=Path)
    a = p.parse_args()
    verify(a.server.resolve(), a.cli.resolve(), a.livekit.resolve() if a.livekit else None)

