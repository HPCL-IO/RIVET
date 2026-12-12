"""Exercise a separately linked Rust extension through RESP and RVT/1."""
import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path

import redis
from verify_network import port, process, wait_for
from verify_wasm import fails
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings/python"))
from rivet import Client


def check(extension, server, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_JOURNAL=str(root / "changes.log"), RIVET_FSYNC="always", RIVET_SNAPSHOT=str(root / "store.snap"))
    options = dict(port=rp, protocol=3, driver_info=None, single_connection_client=True)
    with process(extension, [], env, root / "example.log") as child, redis.Redis(**options) as db:
        wait_for(db.ping, [child])
        cmd = db.execute_command
        assert cmd("SAMPLE.ADD", "ledger", 28) == 28
        assert cmd("TYPE", "ledger") == b"sample.counter"
        with Client.connect(port=np) as native:
            assert native.call("sample.count", "ledger") == 28
            assert native.call("sample.add", "ledger", "2") == 30
        epoch, rev, value = cmd("RVGET", "ledger")
        assert value == [b"sample.counter", 1, (30).to_bytes(8, "big")]
        assert cmd("RVCAS", epoch, 1, "ledger", rev, "RVEXT", "sample.add", 1, "ledger", 1) == 31
        assert cmd("sample.transfer", "ledger", "savings", 5) == 5
        assert cmd("sample.count", "ledger") == 26
        cmd("sample.add", "full", 2**63 - 1)
        fails("overflow", lambda: cmd("sample.transfer", "ledger", "full", 1))
        assert cmd("sample.count", "ledger") == 26
        fails("count", lambda: cmd("RVEXT", "sample.transfer", 1, "ledger", "savings", 1))
        fails("read-only", lambda: cmd("RVEXT_RO", "sample.add", 1, "ledger", 1))
        fails("wrong", lambda: db.get("ledger"))
        assert db.copy("ledger", "other")
        assert cmd("sample.count", "other") == 26
        cmd("MULTI", "ROLLBACK")
        cmd("sample.add", "ledger", 100)
        cmd("sample.transfer", "ledger", "full", 1)
        fails("overflow", lambda: cmd("EXEC"))
        assert cmd("sample.count", "ledger") == 26
        cmd("ACL", "SETUSER", "reader", "on", ">secret", "%R~ledger", "+rvext_ro|sample.count")
        with redis.Redis(**options, username="reader", password="secret") as reader:
            assert reader.execute_command("sample.count", "ledger") == 26
            fails("permission", lambda: reader.execute_command("sample.count", "other"))
            fails("permission", lambda: reader.execute_command("sample.add", "ledger", 1))
        db.save()
        # A graceful stop after journal replay can replace the live snapshot.
        saved = root / "before-replay.snap"
        shutil.copyfile(env["RIVET_SNAPSHOT"], saved)
        cmd("sample.add", "ledger", 3)
        child.kill()
        child.wait(5)
    with process(extension, [], env, root / "restored.log") as child, redis.Redis(**options) as db:
        wait_for(db.ping, [child])
        assert db.execute_command("sample.count", "ledger") == 29
    del env["RIVET_JOURNAL"]
    env["RIVET_SNAPSHOT"] = str(saved)
    with process(server, [], env, root / "opaque.log") as child, redis.Redis(**options) as db:
        wait_for(db.ping, [child])
        assert db.type("ledger") == b"sample.counter"
        assert db.execute_command("RVGET", "ledger")[2][-1] == (26).to_bytes(8, "big")
        fails("unknown", lambda: db.execute_command("sample.count", "ledger"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--extension", required=True)
    parser.add_argument("--server", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(args.extension, args.server, Path(directory))
    print("Rust extension names, typed values, ACLs, rollback, native access and recovery passed")
