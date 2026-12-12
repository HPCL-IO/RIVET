"""Check password rotation, private configuration rewrite and encrypted TLS keys."""

import argparse
from hashlib import sha256
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import tempfile

import redis

from verify_network import port, process, wait_for, wait_for_port
from verify_tracking import Wire


def replica_login(exe, root):
    addresses = set()
    while len(addresses) < 4:
        addresses.add(port())
    a, b, na, nb = addresses
    primary_env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{a}", RIVET_NATIVE_BIND=f"127.0.0.1:{na}",
                       RIVET_REDIS_COMPAT="8.0")
    follower_env = dict(primary_env, RIVET_REDIS_BIND=f"127.0.0.1:{b}", RIVET_NATIVE_BIND=f"127.0.0.1:{nb}",
                        RIVET_REPLICAOF=f"127.0.0.1:{a}", RIVET_REPL_USER="upstream",
                        RIVET_REPL_PASSWORD="unconfigured", RIVET_CONFIG=str(root / "replica.conf"))
    primary, follower = (redis.Redis(port=p, protocol=2) for p in (a, b))
    original, replacement = secrets.token_hex(20).encode(), secrets.token_hex(20).encode()
    with process(exe, [], primary_env, root / "upstream.log") as p:
        wait_for(primary.ping, [p])
        assert primary.execute_command("ACL", "SETUSER", "upstream", "on", b">" + original, "+@all", "~*", "&*")
        assert primary.set("first", "setting")
        with process(exe, [], follower_env, root / "replica.log") as f:
            wait_for(follower.ping, [f])
            assert follower.info("replication")["master_link_status"] == "down"
            assert follower.execute_command("CONFIG", "SET", "masteruser", "upstream", "masterauth", original)
            wait_for(lambda: follower.get("first") == b"setting", [p, f])
            assert primary.execute_command("ACL", "SETUSER", "upstream", "resetpass", b">" + replacement)
            wait_for(lambda: follower.info("replication")["master_link_status"] == "down", [p, f])
            assert primary.set("second", "rotated")
            assert follower.config_set("masterauth", replacement)
            wait_for(lambda: follower.get("second") == b"rotated", [p, f])
            assert follower.config_rewrite()
        assert primary.set("third", "persisted")
        with process(exe, [], follower_env, root / "replica-restart.log") as f:
            wait_for(lambda: follower.get("third") == b"persisted", [p, f])
    primary.close()
    follower.close()


def verify(exe):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        rp, np = port(), port()
        config = root / "runtime.conf"
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
                   RIVET_NATIVE_BIND=f"127.0.0.1:{np}", RIVET_CONFIG=str(config),
                   RIVET_REDIS_COMPAT="8.0")
        password = secrets.token_bytes(32)
        upstream = secrets.token_bytes(24)
        tls = secrets.token_hex(20).encode()
        user_pass = secrets.token_hex(12).encode()
        with process(exe, [], env, root / "first.log") as child:
            wait_for_port(rp, [child])
            admin = Wire(rp)
            limited = Wire(rp)
            try:
                assert admin.call("ACL", "SETUSER", "operator", "on", b">" + user_pass,
                                  "+config|set", "+ping", "~*") == b"+OK"
                assert limited.call("AUTH", "operator", user_pass) == b"+OK"
                assert limited.call("CONFIG", "SET", "masterauth", upstream).startswith(b"-NOPERM")
                assert admin.call("CONFIG", "SET", "slowlog-log-slower-than", 0) == b"+OK"
                assert admin.call("CONFIG", "SET", "requirepass", password, "masterauth", upstream,
                                  "tls-key-file-pass", tls) == b"+OK"
                assert admin.call("CONFIG", "SET", "requirepass", b"unused", "hz", 700).startswith(b"-ERR")
                other = Wire(rp)
                try:
                    assert other.call("PING").startswith(b"-NOAUTH")
                    assert other.call("AUTH", b"unused").startswith(b"-WRONGPASS")
                    assert other.call("AUTH", password) == b"+OK"
                    assert other.call("PING") == b"+PONG"
                finally:
                    other.close()
                logged = admin.call("SLOWLOG", "GET", -1)
                assert any(row[3] == [b"CONFIG", b"SET", b"requirepass", b"(redacted)",
                                      b"masterauth", b"(redacted)", b"tls-key-file-pass",
                                      b"(redacted)"] for row in logged)
                assert admin.call("CONFIG", "REWRITE") == b"+OK"
            finally:
                limited.close()
                admin.close()
        data = config.read_bytes()
        assert password not in data and upstream not in data and tls not in data
        assert sha256(password).hexdigest().encode().hex().encode() in data
        if os.name == "posix":
            assert config.stat().st_mode & 0o077 == 0
        certificate, key = root / "identity.pem", root / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                        "-keyout", str(key), "-out", str(certificate), "-passout", "stdin"],
                       input=tls + b"\n", stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=True)
        env.update(RIVET_TLS_KEY=str(key), RIVET_TLS_CERT=str(certificate))
        secure = redis.Redis(host="localhost", port=rp, ssl=True, ssl_ca_certs=str(certificate),
                             ssl_cert_reqs=ssl.CERT_REQUIRED, password=password)
        with process(exe, [], env, root / "tls.log") as child:
            wait_for(secure.ping, [child])
            try:
                secure.config_set("tls-key-file-pass", "wrong")
            except redis.ResponseError as error:
                assert "private key" in str(error)
            else:
                raise AssertionError("accepted an incorrect key passphrase")
            assert secure.config_rewrite()
        with process(exe, [], env, root / "restart.log") as child:
            wait_for(secure.ping, [child])
            assert secure.config_set("requirepass", "")
            fresh = redis.Redis(host="localhost", port=rp, ssl=True, ssl_ca_certs=str(certificate))
            assert fresh.ping()
            fresh.close()
        secure.close()
        replica_login(exe, root)
    print("Runtime credentials passed authorization, atomic rotation, private rewrite, restart and encrypted TLS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    verify(parser.parse_args().server.resolve())
