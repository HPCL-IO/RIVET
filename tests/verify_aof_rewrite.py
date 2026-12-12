"""Verify asynchronous journal rewrites, active history and reload from a compact baseline."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import tempfile

import redis

from verify_network import port, process, wait_for


@contextmanager
def server(binary, root, snapshot, **options):
    rp = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND="127.0.0.1:0",
               RIVET_ENABLE_DEBUG="1", RIVET_SNAPSHOT=str(snapshot), RIVET_SNAPSHOT_SECONDS="600", **options)
    with process(binary, [], env, root / "rewrite-server.log") as child:
        with redis.Redis(host="127.0.0.1", port=rp, protocol=2, socket_timeout=5) as client:
            wait_for(client.ping, [child])
            yield client


def completed(c, n=1, status="ok"):
    def ready():
        info = c.info("persistence")
        return (info["aof_rewrites"] >= n and info["aof_rewrite_in_progress"] == 0
                and info["aof_last_bgrewrite_status"] == status)
    wait_for(ready)


def seed(c):
    assert c.execute_command("XADD", "stream", "1-0", "field", "old") == b"1-0"
    assert c.execute_command("XADD", "stream", "2-0", "field", "new") == b"2-0"
    c.xgroup_create("stream", "group", "0-0")
    c.xreadgroup("group", "pending-owner", {"stream": ">"}, count=1)
    c.execute_command("XGROUP", "CREATECONSUMER", "stream", "group", "empty-owner")
    c.xdel("stream", "2-0")
    assert c.xadd("empty", {"x": "y"}, id="9-0", maxlen=0, approximate=False) == b"9-0"
    with c.pipeline(transaction=False) as pipe:
        for n in range(96):
            pipe.set(f"seed:{n}", bytes([n]) * 8192)
        pipe.set(b"binary\x00", b"\xffsecret-payload\x00\xfe")
        pipe.execute()


def check(c):
    assert c.get(b"binary\x00") == b"\xffsecret-payload\x00\xfe"
    assert c.xinfo_stream("stream")["last-generated-id"] == b"2-0"
    empty = c.xinfo_stream("empty")
    assert empty["length"] == 0 and empty["last-generated-id"] == b"9-0"
    consumers = {row["name"]: row["pending"] for row in c.xinfo_consumers("stream", "group")}
    assert consumers == {b"empty-owner": 0, b"pending-owner": 1}


def rewrite(c):
    assert c.execute_command("BGREWRITEAOF") in (True, b"Background append only file rewriting started")


def verify(binary, root):
    snap = root / "offline"
    output = root / "offline.rewrite.rvlog"
    with server(binary, root, snap) as c:
        seed(c)
        rewrite(c)
        assert c.set("late", "after rewrite")
        completed(c)
        c.delete("stream", "empty", b"binary\x00")
        c.execute_command("DEBUG", "LOADAOF")
        assert c.get("late") is None and not c.info("persistence")["aof_enabled"]
        check(c)
        c.config_set("rdb-key-save-delay", 10000)
        assert c.bgsave()
        assert c.execute_command("BGREWRITEAOF") in (True, b"Background append only file rewriting scheduled")
        info = c.info("persistence")
        assert info["aof_rewrite_scheduled"] == 1 and info["aof_rewrite_in_progress"] == 0
        c.set("during-snapshot", "retained")
        c.config_set("rdb-key-save-delay", 0)
        completed(c, 2)
        assert c.info("persistence")["aof_rewrite_scheduled"] == 0
        c.delete("during-snapshot")
        c.execute_command("DEBUG", "LOADAOF")
        assert c.get("during-snapshot") == b"retained"
    with server(binary, root, snap) as c:
        c.set("fresh", "kept on error")
        image = output.read_bytes()
        corrupt = bytearray(image)
        corrupt[-1] ^= 0xff
        output.write_bytes(corrupt)
        try:
            c.execute_command("DEBUG", "LOADAOF")
        except redis.ResponseError:
            pass
        else:
            raise AssertionError("damaged rewrite was accepted")
        assert c.get("fresh") == b"kept on error"
        output.write_bytes(image)
        c.execute_command("DEBUG", "LOADAOF")
        check(c)
    secret = root / "key"
    secret.write_bytes(os.urandom(32))
    active = root / "active.rvlog"
    snap = root / "active.snap"
    with server(binary, root, snap, RIVET_JOURNAL=str(active), RIVET_FSYNC="always",
                RIVET_STORAGE_KEY_FILE=str(secret)) as c:
        seed(c)
        token, before, size = c.execute_command("RVBACKUP")
        prefix = c.execute_command("RVBACKUP", token, 0, size)
        rewrite(c)
        c.set("late", "committed after capture")
        completed(c)
        assert c.execute_command("RVBACKUP", token, 0, size) == prefix
        assert c.execute_command("RVBACKUP")[1] > before
        c.execute_command("DEBUG", "LOADAOF")
        assert c.get("late") == b"committed after capture"
        check(c)
    encrypted = (root / "active.snap.rewrite.rvlog").read_bytes()
    assert encrypted.startswith(b"RIVETJL\x02") and b"secret-payload" not in encrypted
    with server(binary, root, snap, RIVET_JOURNAL=str(active), RIVET_FSYNC="always",
                RIVET_STORAGE_KEY_FILE=str(secret)) as c:
        assert c.get("late") == b"committed after capture"
        check(c)
    print("Background journal rewrite, stream metadata, encrypted recovery, retained backup history, "
          "restart, concurrent writes and corrupt reload rollback passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), Path(tmp))
