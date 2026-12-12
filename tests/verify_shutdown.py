"""Exercise administrator shutdown over a real socket and verify restart state."""

import argparse
from contextlib import closing, contextmanager
import os
from pathlib import Path
import tempfile

from verify_network import port, process, wait_for_port
from verify_tracking import Wire


def check(exe, root):
    @contextmanager
    def server(enabled, snapshot=True):
        redis, native = port(), port()
        while redis == native:
            native = port()
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{redis}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
            RIVET_ENABLE_SHUTDOWN=str(int(enabled)),
            RIVET_SNAPSHOT_SECONDS="3600",
        )
        if snapshot:
            env["RIVET_SNAPSHOT"] = str(root / "database.rvdb")
        else:
            env["RIVET_JOURNAL"] = str(root / "log.rvlog")
            env["RIVET_FSYNC"] = "everysec"
        with process(exe, [], env, root / "server.log") as child:
            wait_for_port(redis, [child])
            with closing(Wire(redis)) as conn:
                yield child, conn, redis

    def shutdown(child, conn, *args):
        conn.send("SHUTDOWN", *args)
        assert conn.stream.read(1) == b""
        assert child.wait(10) == 0

    with server(False) as (_, conn, _):
        assert b"disabled" in conn.call("SHUTDOWN")
        assert conn.call("PING") == b"+PONG"

    with server(True) as (child, conn, redis):
        assert conn.call("ACL", "SETUSER", "reader", "on", "nopass", "~*", "+@read") == b"+OK"
        with closing(Wire(redis)) as limited:
            assert limited.call("AUTH", "reader", "x") == b"+OK"
            assert limited.call("SHUTDOWN").startswith(b"-NOPERM")
        assert conn.call("SHUTDOWN", "invalid").startswith(b"-ERR")
        assert conn.call("MULTI") == b"+OK"
        assert conn.call("SET", "key", "discarded") == b"+QUEUED"
        assert b"transaction" in conn.call("SHUTDOWN")
        assert conn.call("EXEC").startswith(b"-EXECABORT")
        assert conn.call("GET", "key") is None
        assert conn.call("SET", "key", "saved") == b"+OK"
        shutdown(child, conn, "SAVE")

    with server(True) as (child, conn, _):
        assert conn.call("GET", "key") == b"saved"
        assert conn.call("SET", "key", "temporary") == b"+OK"
        shutdown(child, conn, "NOSAVE")
    with server(True) as (child, conn, _):
        assert conn.call("GET", "key") == b"saved"
        shutdown(child, conn)
    with server(True, False) as (child, conn, _):
        assert conn.call("SHUTDOWN", "SAVE").startswith(b"-ERR")
        assert conn.call("SET", "key", "journal") == b"+OK"
        shutdown(child, conn, "NOSAVE")
    with server(True, False) as (child, conn, _):
        assert conn.call("GET", "key") == b"journal"
        shutdown(child, conn)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    with tempfile.TemporaryDirectory() as tmp:
        check(parser.parse_args().server.resolve(), Path(tmp))
    print("Shutdown enablement, ACL, transaction rejection, SAVE, NOSAVE and journal recovery passed.")
