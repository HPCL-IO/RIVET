"""Compile a freestanding Rust guest and exercise its ABI and durable effects."""
import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import redis
from verify_network import port, process, wait_for


def fails(text, action):
    try:
        action()
    except redis.ResponseError as error:
        choices = text if isinstance(text, tuple) else (text,)
        assert any(choice.lower() in str(error).lower() for choice in choices), str(error)
    else:
        raise AssertionError(f"expected {text}")


def compile_guest(path, output):
    subprocess.run(["rustc", "--edition=2024", "--target", "wasm32-unknown-unknown",
                    "--crate-type", "cdylib", "-C", "opt-level=s", "-C", "panic=abort",
                    "-C", "strip=symbols", str(path), "-o", str(output)], check=True)
    return output.read_bytes()


def check_replica(server, directory, primary, rp, module):
    follower, native = port(), port()
    while native == follower:
        native = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{follower}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{native}", RIVET_REPLICAOF=f"127.0.0.1:{rp}")
    with process(server, [], env, directory / "follower.log") as proc, redis.Redis(port=follower) as r:
        wait_for(lambda: r.execute_command("RVWASM", "LIST") == [b"reader", b"test", b"upper"], [proc])
        assert r.execute_command("RVWCALL_RO", "reader", 0) == 37
        fails("read only", lambda: r.execute_command("RVWASM", "DELETE", "reader"))
        primary.execute_command("RVWASM", "LOAD", "delta", "READ", module)
        wait_for(lambda: b"delta" in r.execute_command("RVWASM", "LIST"), [proc])
        assert r.execute_command("RVWCALL_RO", "delta", 0) == 37
        primary.execute_command("RVWASM", "DELETE", "delta")
        wait_for(lambda: b"delta" not in r.execute_command("RVWASM", "LIST"), [proc])


def check(server, directory):
    tests = Path(__file__).resolve().parent
    module = compile_guest(tests / "fixtures" / "wasm.rs", directory / "guest.wasm")
    example = compile_guest(tests.parent / "examples" / "wasm" / "uppercase.rs", directory / "upper.wasm")
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
               RIVET_JOURNAL=str(directory / "effects.log"), RIVET_FSYNC="always", RIVET_SNAPSHOT=str(directory / "data.snap"))
    opts = dict(port=rp, socket_timeout=3, protocol=3, driver_info=None)
    with process(server, [], env, directory / "server.log") as child, redis.Redis(**opts) as r:
        wait_for(r.ping, [child])
        cmd = r.execute_command
        assert cmd("RVWASM", "LOAD", "upper", "WRITE", example) == b"OK"
        assert cmd("RVWCALL", "upper", 1, "title", b"example\x00!") == b"EXAMPLE\x00!"
        assert r.get("title") == b"EXAMPLE\x00!"
        cmd("RVWASM", "LOAD", "test", "WRITE", module)
        cmd("RVWASM", "LOAD", "reader", "READ", module)
        fails("exists", lambda: cmd("RVWASM", "LOAD", "test", "READ", module))
        fails("WebAssembly", lambda: cmd("RVWASM", "LOAD", "test", "READ", "REPLACE", b"wrong"))
        fails("WebAssembly", lambda: cmd("RVWASM", "LOAD", "unknown_import", "READ", module.replace(b"rivet", b"other", 1)))
        assert cmd("RVWASM", "LIST") == [b"reader", b"test", b"upper"]
        check_replica(server, directory, r, rp, module)
        fails("read-only", lambda: cmd("RVWCALL_RO", "test", 0))
        fails("read-only", lambda: cmd("RVWCALL_RO", "reader", 1, "title", "t"))
        assert r.get("title") == b"EXAMPLE\x00!"
        value = bytes(range(256))
        assert cmd("RVWCALL", "test", 2, "shared", "shared", "s", value) == value
        assert cmd("RVWCALL_RO", "reader", 1, "shared", "r") == value
        assert cmd("RVWCALL_RO", "reader", 1, "missing", "r") == -1
        r.lpush("collection", "item")
        fails("wrongtype", lambda: cmd("RVWCALL_RO", "reader", 1, "collection", "r"))
        for mode, message in [("t", "unreachable"), ("p", "memory"), ("m", "grow"), ("i", ("instruction limit", "deadline"))]:
            fails(message, lambda: cmd("RVWCALL", "test", 1, "shared", mode))
            assert r.get("shared") == value
        cmd("ACL", "SETUSER", "limited", "on", ">secret", "~shared", "+rvwcall_ro")
        with redis.Redis(**opts, username="limited", password="secret") as limited:
            fails("permission", lambda: limited.execute_command("RVWCALL_RO", "reader", 1, "shared", "r"))
            cmd("ACL", "SETUSER", "limited", "+get")
            assert limited.execute_command("RVWCALL_RO", "reader", 1, "shared", "r") == value
            fails("permission", lambda: limited.execute_command("RVWCALL_RO", "reader", 1, "title", "r"))
        r.save()
        # A graceful stop after journal replay can replace the live snapshot.
        saved = directory / "before-replay.snap"
        shutil.copyfile(env["RIVET_SNAPSHOT"], saved)
        assert cmd("RVWCALL", "test", 1, "title", "d") == 1 and r.get("title") is None
        cmd("RVWASM", "DELETE", "upper")
        child.kill()
        child.wait(5)
    with process(server, [], env, directory / "journal.log") as child, redis.Redis(**opts) as r:
        wait_for(r.ping, [child])
        assert r.execute_command("RVWASM", "LIST") == [b"reader", b"test"]
        assert r.execute_command("RVWCALL_RO", "reader", 1, "shared", "r") == value
        assert r.get("title") is None
    del env["RIVET_JOURNAL"]
    env["RIVET_SNAPSHOT"] = str(saved)
    with process(server, [], env, directory / "snapshot.log") as child, redis.Redis(**opts) as r:
        wait_for(r.ping, [child])
        assert r.execute_command("RVWASM", "LIST") == [b"reader", b"test", b"upper"]
        assert r.get("title") == b"EXAMPLE\x00!"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.server, Path(tmp))
    print("WebAssembly ABI, sandbox, ACLs, snapshots and journal recovery passed")
