"""Compare Redis command framing and randomized collection replies on private servers."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import tempfile
import uuid

import redis
from verify_network import port, process, wait_for
from verify_tracking import Wire


def exercise(port, prefix):
    r = redis.Redis(port=port, protocol=2)
    lease = prefix.encode()
    key = lease + b":set"
    h = lease + b":hash"
    quoted = lease + b" special"
    try:
        assert r.sadd(key, "a", "b", "c") == 3
        assert set(r.execute_command("SRANDMEMBER", key, 9)) == {b"a", b"b", b"c"}
        repeated = r.execute_command("SRANDMEMBER", key, -30)
        assert len(repeated) == 30 and set(repeated) <= {b"a", b"b", b"c"}
        assert r.execute_command("SPOP", key, 0) == []
        popped = r.execute_command("SPOP", key, 1)
        assert len(popped) == 1 and not r.sismember(key, popped[0])
        assert r.hset(h, mapping={"a": 1, "b": 2}) == 2
        wire = Wire(port)
        try:
            wire.sock.sendall(b"\r\nSET '" + quoted + b'\' "a\\x00b\\n"\r\n')
            assert wire.reply() == b"+OK"
            assert r.get(quoted) == b"a\x00b\n"
            assert set(wire.call("HRANDFIELD", h, 9, "WITHVALUES")[::2]) == {b"a", b"b"}
            assert wire.call("HELLO", 3)[b"proto"] == 3
            assert dict(wire.call("HRANDFIELD", h, 9, "WITHVALUES")) == {
                b"a": b"1",
                b"b": b"2",
            }
            assert (
                wire.call("GEOHASH", lease) == [] and wire.call("GEOPOS", lease) == []
            )
        finally:
            wire.close()
        assert set(r.scan_iter(match=lease + b"*", _type="hash")) == {h}
        assert set(r.scan_iter(match=lease + b"*", _type="string")) == {quoted}
        assert r.randomkey() is not None
        assert set(r.execute_command("SPOP", key, 8)).isdisjoint(
            popped
        ) and not r.exists(key)
    finally:
        r.delete(key, h, quoted)
        r.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--redis-port", type=int, required=True)
    args = parser.parse_args()
    rp, np = port(), port()
    while np == rp:
        np = port()
    with tempfile.TemporaryDirectory() as d, ExitStack() as stack:
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
        )
        proc = stack.enter_context(
            process(args.server.resolve(), [], env, Path(d) / "server.log")
        )
        r = stack.enter_context(redis.Redis(port=rp, protocol=2))
        wait_for(r.ping, [proc], 30)
        for endpoint in (args.redis_port, rp):
            exercise(endpoint, "wire-" + uuid.uuid4().hex)
    print(
        "Quoted binary inline commands, RESP2/3 sample shapes, SCAN TYPE and empty geo queries passed on both servers."
    )


if __name__ == "__main__":
    main()
