"""Exercise Redis admission ordering and native rollback on the same database."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import tempfile

import redis

from verify_native_topology import Client, batch
from verify_network import port, process, wait_for
from verify_rvt2 import GLOBAL, put
from verify_tracking import Wire


def verify(server, root):
    resp, native = port(), port()
    while native == resp:
        native = port()
    env = dict(os.environ, RIVET_REDIS_COMPAT="8.0",
               RIVET_REDIS_BIND=f"127.0.0.1:{resp}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_CONFIG=str(root / "settings"), RIVET_JOURNAL=str(root / "journal"),
               RIVET_FSYNC="always")
    with process(server, [], env, root / "first.log") as proc, redis.Redis(port=resp) as admin:
        wait_for(admin.ping, [proc])
        assert admin.config_get("rivet-script-timeout-ms") == {"rivet-script-timeout-ms": "30000"}
        admin.config_set("rivet-script-timeout-ms", 1300)
        assert admin.config_get("rivet-script-timeout-ms") == {"rivet-script-timeout-ms": "1300"}
        cap = admin.info("memory")["used_memory"] + 96 * 1024
        admin.config_set("maxmemory-policy", "volatile-random")
        admin.config_set("maxmemory", cap)
        with closing(Wire(resp)) as observer, Client(native) as writer:
            observer.call("HELLO", 3)
            assert observer.call("CLIENT", "TRACKING", "ON", "NOLOOP") == b"+OK"
            assert observer.call("SET", b"volatile:\xff", "x", "PX", 60000) == b"+OK"
            assert observer.call("GET", b"volatile:\xff") == b"x"
            assert writer.request(batch(1, 0, put(b"must-rollback", b"x" * 240000)))[1] == (GLOBAL, 8)
            assert observer.call("EXISTS", b"volatile:\xff") == 1
            observer.send("SETBIT", "bitmap", 1600000, 1)
            observer.send("GETBIT", "bitmap", 1600000)
            observer.send("EXISTS", b"volatile:\xff")
            assert observer.reply() == 0
            assert observer.reply() == [b"invalidate", [b"volatile:\xff"]]
            assert observer.reply() == 1
            assert observer.reply() == 0
            assert observer.call("SET", "rejected", "x").startswith(b"-OOM")
        assert admin.info("stats")["evicted_keys"] == 1
        admin.config_set("maxmemory", 0)
        assert not admin.exists("must-rollback", "rejected")
        proc.kill()
        proc.wait(5)
    with process(server, [], env, root / "second.log") as proc, redis.Redis(port=resp) as admin:
        wait_for(admin.ping, [proc])
        assert admin.getbit("bitmap", 1600000) == 1
        assert not admin.exists(b"volatile:\xff", b"must-rollback", b"rejected")
    print("Redis pre-command admission, pipeline ordering, native rollback and journal replay passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    with tempfile.TemporaryDirectory() as tmp:
        verify(parser.parse_args().server.resolve(), Path(tmp))
