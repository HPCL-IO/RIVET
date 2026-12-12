"""Verify trigger delivery, rolled-back events, halted consumers and recovery."""
import argparse
import os
import tempfile
import time
from pathlib import Path

import redis
from verify_network import port, process, wait_for
from verify_wasm import compile_guest, fails


def replication(server, directory, primary, primary_port, child):
    primary.execute_command("RVTRIGGER", "ADD", "replicate", "watched", "count", "replicated_total")
    follower, native = port(), port()
    while native == follower:
        native = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{follower}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_REPLICAOF=f"127.0.0.1:{primary_port}")
    with process(server, [], env, directory / "replica.log") as replica, redis.Redis(port=follower, protocol=3) as db:
        wait_for(lambda: b"replicate" in db.execute_command("RVTRIGGER", "LIST"), [replica])
        fails("read only", lambda: db.execute_command("RVTRIGGER", "DROP", "replicate"))
        primary.set("watched", "first")
        wait_for(lambda: db.get("replicated_total") == (1).to_bytes(8, "little"), [child, replica])
        assert db.execute_command("RVTRIGGER", "STATUS", "replicate")[b"completed"] == 1
        db.execute_command("REPLICAOF", "NO", "ONE")
        db.set("watched", "second")
        wait_for(lambda: db.get("replicated_total") == (2).to_bytes(8, "little"), [replica])
        assert primary.get("replicated_total") == (1).to_bytes(8, "little")
    primary.execute_command("RVTRIGGER", "DROP", "replicate")


def check(server, directory, module_path=None):
    root = Path(__file__).resolve().parents[1]
    module = (module_path.read_bytes() if module_path else
              compile_guest(root / "examples/wasm/count_events.rs", directory / "count.wasm"))
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_JOURNAL=str(directory / "changes.log"), RIVET_FSYNC="always", RIVET_RING_CAPACITY="4")
    opts = dict(port=rp, protocol=3, single_connection_client=True, driver_info=None, socket_timeout=5)
    with process(server, [], env, directory / "initial.log") as child, redis.Redis(**opts) as db:
        wait_for(db.ping, [child])
        cmd = db.execute_command
        cmd("RVWASM", "LOAD", "count", "WRITE", module)
        cmd("RVTRIGGER", "ADD", "metric", "*", "count", "total")
        status = lambda: cmd("RVTRIGGER", "STATUS", "metric")
        fails("exists", lambda: cmd("RVTRIGGER", "ADD", "metric", "*", "count", "total"))
        cmd("MULTI", "ROLLBACK")
        cmd("SET", "source", "1")
        cmd("SET", "source", "2")
        assert len(cmd("EXEC")) == 2
        wait_for(lambda: status()[b"completed"] == 2, [child])
        assert int.from_bytes(db.get("total"), "little") == 2
        cmd("MULTI", "ROLLBACK")
        cmd("SET", "source", "discard")
        cmd("HSET", "source", "f", "v")
        fails("command", lambda: cmd("EXEC"))
        assert db.get("source") == b"2" and status()[b"pending"] == 0
        db.delete("source")
        wait_for(lambda: status()[b"completed"] == 3, [child])
        cmd("SET", "temporary", "v", "PX", 100)
        wait_for(lambda: status()[b"completed"] == 5, [child])
        assert status()[b"skipped"] == 0
        cmd("RVWASM", "DELETE", "count")
        db.set("paused", "queued")
        wait_for(lambda: status()[b"attempts"] == 3, [child])
        assert status()[b"pending"] == 1 and b"not found" in status()[b"error"]
        child.kill()
        child.wait(5)
    with process(server, [], env, directory / "restored.log") as child, redis.Redis(**opts) as db:
        wait_for(db.ping, [child])
        cmd = db.execute_command
        status = lambda: cmd("RVTRIGGER", "STATUS", "metric")
        assert status()[b"pending"] == 1 and status()[b"attempts"] == 3
        cmd("RVWASM", "LOAD", "count", "WRITE", module)
        cmd("RVTRIGGER", "RETRY", "metric")
        wait_for(lambda: status()[b"completed"] == 6, [child])
        assert int.from_bytes(db.get("total"), "little") == 6
        cmd("MULTI", "ROLLBACK")
        for i in range(12):
            cmd("SET", "key", str(i))
        assert len(cmd("EXEC")) == 12
        wait_for(lambda: status()[b"pending"] == 0, [child])
        assert status()[b"skipped"] == 8 and status()[b"completed"] == 10
        assert cmd("RVTRIGGER", "LIST") == [b"metric"]
        assert cmd("RVTRIGGER", "DROP", "metric") == 1
        assert cmd("RVTRIGGER", "LIST") == []
        db.set("extra", "v")
        time.sleep(.25)
        assert int.from_bytes(db.get("total"), "little") == 10
        replication(server, directory, db, rp, child)
        cmd("ACL", "SETUSER", "worker", "on", ">secret", "~*", "&*", "+@all")
        with redis.Redis(**opts, username="worker", password="secret") as worker:
            worker.execute_command("RVTRIGGER", "ADD", "restricted", "source", "count", "total")
        cmd("ACL", "SETUSER", "worker", "-set")
        db.set("source", "event")
        limited = lambda: cmd("RVTRIGGER", "STATUS", "restricted")
        wait_for(lambda: limited()[b"attempts"] == 3, [child])
        assert b"permission" in limited()[b"error"] and int.from_bytes(db.get("total"), "little") == 10
        cmd("ACL", "SETUSER", "worker", "+set")
        cmd("RVTRIGGER", "RETRY", "restricted")
        wait_for(lambda: limited()[b"completed"] == 1, [child])
        assert int.from_bytes(db.get("total"), "little") == 11


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True)
    parser.add_argument("--module", type=Path, help="Precompiled examples/wasm/count_events.rs guest")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        check(args.server, Path(temporary), args.module)
    print("Change triggers, bounded history, atomic delivery, retry and crash recovery passed")
