"""Exercise both native TCP listeners and check for active kernel rings on Linux."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings/python"))
from rivet import Client


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(server):
    native, resp = port(), port()
    while native == resp:
        resp = port()
    env = dict(
        os.environ,
        RIVET_REDIS_BIND=f"127.0.0.1:{resp}",
        RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
        RIVET_NETWORK_BACKEND="io_uring",
    )
    with (
        tempfile.TemporaryDirectory() as tmp,
        (Path(tmp) / "server.log").open("w+b") as log,
    ):
        child = subprocess.Popen([server], env=env, stdout=log, stderr=log)
        try:
            end = time.monotonic() + 30
            while True:
                if child.poll() is not None or time.monotonic() >= end:
                    log.seek(0)
                    raise RuntimeError(log.read().decode(errors="replace"))
                try:
                    with Client.connect(port=native) as c:
                        if c.call("PING") == "PONG":
                            break
                except OSError:
                    time.sleep(0.05)
            fds = Path(f"/proc/{child.pid}/fd")
            handles = []
            for f in fds.iterdir():
                try:
                    handles.append(os.readlink(f))
                except FileNotFoundError:
                    pass
            assert sum("io_uring" in h for h in handles) >= 2, handles

            def exchange(i):
                key = f"uring:{i}"
                data = bytes([i]) * 131072
                with Client.connect(port=native) as c:
                    assert c.call("SET", key, data) == "OK"
                with (
                    socket.create_connection(("127.0.0.1", resp), 10) as s,
                    closing(s.makefile("rb")) as reader,
                ):
                    s.sendall(f"GET {key}\r\nPING\r\n".encode())
                    s.shutdown(socket.SHUT_WR)
                    assert reader.readline() == f"${len(data)}\r\n".encode()
                    assert (
                        reader.read(len(data)) == data and reader.readline() == b"\r\n"
                    )
                    assert reader.readline() == b"+PONG\r\n"

            with ThreadPoolExecutor(12) as pool:
                list(pool.map(exchange, range(32)))
            child.terminate()
            assert child.wait(10) == 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    print(
        "Both TCP listeners used kernel rings; native writes, pipelined reads, half-close and shutdown passed."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    check(parser.parse_args().server.resolve())
