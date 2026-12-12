"""Run four independent native clients against a disposable RIVET process."""
import argparse
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bindings" / "python"))
from rivet import Client, Lagged


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def verify(server, go_test):
    native, resp = port(), port()
    while resp == native:
        resp = port()
    password = secrets.token_hex(16)
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_NATIVE_BIND=f"127.0.0.1:{native}", RIVET_REDIS_BIND=f"127.0.0.1:{resp}",
               RIVET_PASSWORD=password, RIVET_RING_CAPACITY="2")
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["javac", "--release", "17", "-Xlint:all", "-Werror", "-d", tmp,
                        ROOT / "bindings/java/io/hpcl/rivet/Client.java", ROOT / "tests/bindings/BindingsTest.java"],
                       check=True, timeout=60)
        child = subprocess.Popen([server], env=env)
        try:
            end = time.monotonic() + 10
            while child.poll() is None:
                try:
                    with Client.connect(port=native) as c:
                        c.call("AUTH", password)
                        key = b"\x00\xff"
                        assert c.call(3, key, key) == "OK"
                        start, values = c.snapshot()
                        assert values[key] == key and c.cursor() == start
                    break
                except ConnectionRefusedError:
                    if time.monotonic() >= end:
                        raise
                    time.sleep(0.05)
            else:
                raise RuntimeError("server exited at startup")
            with Client.connect(port=native) as c:
                c.call(45, password)
                assert c.call(3, "interop.python", key) == "OK"
                next_cursor, rows = c.changes(start)
                assert rows == [[start.revision + 1, b"interop.python", key]] and next_cursor == c.cursor()
                assert c.changes(next_cursor) == (next_cursor, [])
            env.update(RIVET_NATIVE_TEST_PORT=str(native), RIVET_NATIVE_TEST_PASSWORD=password)
            subprocess.run(["node", ROOT / "tests/bindings/node.mjs"], env=env, timeout=15, check=True)
            subprocess.run(["java", "-ea", "-cp", tmp, "BindingsTest"], env=env, timeout=15, check=True)
            cmd = [go_test, "-test.run=TestLiveChangeFeed"] if go_test else ["go", "test", "-count=1", "-run", "TestLiveChangeFeed"]
            subprocess.run(cmd, cwd=ROOT / "bindings/go", env=env, timeout=90, check=True)
            with Client.connect(port=native) as c:
                c.call(45, password)
                _, values = c.snapshot()
                assert all(values[b"interop." + lang] == key for lang in (b"python", b"node", b"java", b"go"))
                try:
                    c.changes(start)
                except Lagged:
                    pass
                else:
                    raise AssertionError("expected ring gap")
        finally:
            child.terminate()
            child.wait(5)
    print("Python, Node.js, Java and Go verified binary values, snapshots, cursor advancement and ring gaps")


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--server", type=Path, required=True)
    args.add_argument("--go-test", type=Path, help="precompiled Go test binary")
    opts = args.parse_args()
    verify(opts.server.resolve(), opts.go_test.resolve() if opts.go_test else None)
