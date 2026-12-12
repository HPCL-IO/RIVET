"""Check the packaged CLI against RVT/1, RVT/2, TLS and mutual TLS on the full server."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tempfile

from verify_tls import generate, port, wait_for


@contextmanager
def server(binary, root, acl, **transport):
    address = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_RESP="off", RIVET_REDIS_BIND="127.0.0.1:0",
               RIVET_NATIVE_BIND=f"127.0.0.1:{address}", RIVET_ACL_FILE=str(acl))
    env.update(transport)
    log = root / "cli-server.log"
    with log.open("wb") as sink:
        proc = subprocess.Popen([binary], cwd=root, env=env, stdout=sink, stderr=sink)
        try:
            wait_for(lambda: b"ready." in log.read_bytes(), proc)
            yield f"127.0.0.1:{address}"
        finally:
            proc.terminate()
            proc.wait(10)


def call(cli, address, *args, user=None, password="cli-test", data=None, fail=False, v2=True):
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    if password is not None:
        env["RIVET_PASSWORD"] = password
    if user is not None:
        env["RIVET_USER"] = user
    version = ["--rvt2"] if v2 else []
    proc = subprocess.run([cli, *version, "--addr", address, *args], input=data, env=env,
                          capture_output=True, timeout=10)
    if fail:
        assert proc.returncode != 0 and not proc.stdout, (args, proc.stdout, proc.stderr)
        return proc.stderr
    assert proc.returncode == 0, (args, proc.stderr)
    return proc.stdout


def verify(binary, cli, root, openssl):
    acl = root / "users.acl"
    acl.write_text("user default on >cli-test ~* &* +@all\n"
                   "user reader on >reader-test ~* &* +get\n", encoding="utf-8")
    generate(openssl, root)
    ca = ["--tls-ca", str(root / "server-ca.crt")]
    identity = ["--tls-cert", str(root / "client-a.crt"), "--tls-key", str(root / "client-a.key")]
    with server(binary, root, acl) as address:
        assert b"Unsupported" in call(cli, address, "--cluster", "EPOCH", fail=True)
        assert b"database zero" in call(cli, address, "--cluster", "--db", "1", "EPOCH", fail=True)
        def cmd(*args, **kwargs):
            return call(cli, address, *args, **kwargs)

        assert cmd("PING", v2=False) == b"PONG\n"
        assert cmd("PUT", "example", "value") == b"OK\n"
        assert cmd("GET", "example") == b"value\n"
        assert cmd("GET", "example", v2=False) == b"value\n"
        assert cmd("GET", "example", user="reader", password="reader-test") == b"value\n"
        assert b"Denied" in cmd("PUT", "example", "denied", user="reader", password="reader-test", fail=True)
        cmd("GET", "example", password="wrong", fail=True)
        cmd("GET", "example", password=None, fail=True)
        epoch = cmd("EPOCH").strip().decode("ascii")
        assert re.fullmatch(r"(?:[0-9a-f]{2}){1,128}", epoch)
        revision = int(cmd("REV", "example"))
        guard = ("--if-rev", str(revision), "--epoch", epoch)
        assert cmd(*guard, "PUT", "example", "second") == b"OK\n"
        assert b"Conflict" in cmd(*guard, "PUT", "example", "stale", fail=True)
        assert cmd("GET", "example") == b"second\n"
        assert cmd("--db", "13", "GET", "example") == b"(nil)\n"
        assert cmd("--db", "13", "ADD", "number", "-7") == b"-7\n"
        assert cmd("--db", "13", "ADD", "number", "8") == b"1\n"
        assert cmd("GET", "number") == b"(nil)\n"
        assert cmd("DELETE", "example") == b"1\n"
        assert cmd("DELETE", "example") == b"0\n"
        raw = bytes(range(256)) + b"\x00\xff"
        assert cmd("--stdin", "PUT", "binary", data=raw) == b"OK\n"
        assert cmd("GET", "binary") == raw + b"\n"
        assert cmd("--stdin", "PUT", "vec", data=struct.pack("<3f", 2, 3, -1)) == b"OK\n"
        assert cmd("DOT", "vec", "5", "-2", "3") == b"1\n"
        assert cmd("--stdin", "DOT", "vec", data=struct.pack("<3f", 5, -2, 3)) == b"1\n"
        cmd("--epoch", "+a", "GET", "vec", fail=True)
        cmd("--if-rev", "1", "GET", "vec", fail=True)
        cmd("--tls-name", "localhost", "PUT", "fallback", "bad", fail=True)
        cmd(*ca, "PUT", "fallback", "bad", fail=True)
        assert cmd("GET", "fallback") == b"(nil)\n"

    tls = dict(RIVET_TLS_CERT=str(root / "server-a.crt"), RIVET_TLS_KEY=str(root / "server-a.key"))
    with server(binary, root, acl, **tls) as address:
        assert call(cli, address, *ca, "--tls-name", "localhost", "PUT", "encrypted", "yes") == b"OK\n"
        assert call(cli, address, *ca, "GET", "encrypted", v2=False) == b"yes\n"
        call(cli, address, *ca, "--tls-name", "mismatch.invalid", "GET", "encrypted", fail=True)
        call(cli, address, "--tls-ca", str(root / "client-ca-a.crt"), "GET", "encrypted", fail=True)
        call(cli, address, "GET", "encrypted", fail=True)

    with server(binary, root, acl, **tls, RIVET_TLS_CLIENT_CA=str(root / "client-ca-a.crt")) as address:
        assert call(cli, address, *ca, *identity, "PUT", "mtls", "yes") == b"OK\n"
        assert call(cli, address, *ca, *identity, "GET", "mtls", v2=False) == b"yes\n"
        call(cli, address, *ca, "GET", "mtls", fail=True)
        call(cli, address, *ca, "--tls-cert", str(root / "client-b.crt"), "--tls-key",
             str(root / "client-b.key"), "GET", "mtls", fail=True)

    print("RVT/2 commands, binary input, revision guards, ACL, RVT/1 defaults, "
          "TLS, mTLS and downgrade rejection passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--cli", required=True, type=Path)
    parser.add_argument("--openssl", default=shutil.which("openssl"))
    args = parser.parse_args()
    if not args.openssl:
        parser.error("OpenSSL is required to generate the temporary test identities")
    with tempfile.TemporaryDirectory() as directory:
        verify(args.server.resolve(), args.cli.resolve(), Path(directory), args.openssl)
