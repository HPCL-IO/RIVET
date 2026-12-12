"""Exercise TLS on both listeners using temporary OpenSSL identities."""
import argparse
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager


def generate(openssl, root, server_names="DNS:localhost,IP:127.0.0.1"):
    def run(*args):
        subprocess.run([openssl, *args], cwd=root, check=True, capture_output=True)

    for ca in ("server-ca", "client-ca-a", "client-ca-b"):
        run("req", "-x509", "-nodes", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-subj", f"/CN={ca}", "-days", "2", "-addext", "basicConstraints=critical,CA:true",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-out", f"{ca}.crt", "-keyout", f"{ca}.key")
    for name, ca in (("server-a", "server-ca"), ("server-b", "server-ca"),
                     ("client-a", "client-ca-a"), ("client-b", "client-ca-b")):
        server = name.startswith("server")
        extensions = ["basicConstraints=critical,CA:false", "keyUsage=critical,digitalSignature",
                      "extendedKeyUsage=" + ("serverAuth" if server else "clientAuth")]
        if server:
            extensions.append("subjectAltName=" + server_names)
        (root / "extensions.cnf").write_text("\n".join(extensions) + "\n")
        run("req", "-new", "-nodes", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-subj", f"/CN={name}", "-out", f"{name}.csr", "-keyout", f"{name}.key")
        run("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.crt", "-CAkey", f"{ca}.key",
            "-CAcreateserial", "-days", "2", "-extfile", "extensions.cnf", "-out", f"{name}.crt")


def tls_context(root, client=None):
    ctx = ssl.create_default_context(cafile=str(root / "server-ca.crt"))
    if client:
        ctx.load_cert_chain(root / f"{client}.crt", root / f"{client}.key")
    return ctx


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def connect(ctx, address, name="localhost"):
    sock = socket.create_connection(("127.0.0.1", address), 2)
    try:
        return ctx.wrap_socket(sock, server_hostname=name)
    except BaseException:
        sock.close()
        raise


def ping(sock, native=False):
    if native:
        sock.sendall(b"\x01\x00\x00")
        expected = b"\x01\x00\x00\x00\x04PONG"
    else:
        sock.sendall(b"*1\r\n$4\r\nPING\r\n")
        expected = b"+PONG\r\n"
    reply = b""
    while len(reply) < len(expected):
        chunk = sock.recv(len(expected) - len(reply))
        if not chunk:
            raise ConnectionError("connection closed before PONG")
        reply += chunk
    assert reply == expected, reply


def roundtrip(ctx, address, native=False, name="localhost"):
    with connect(ctx, address, name) as sock:
        if native:
            sock.sendall(b"RVT\x01")
        ping(sock, native)
        return sock.getpeercert(binary_form=True)


def must_reject(ctx, address, native=False, name="localhost"):
    try:
        roundtrip(ctx, address, native, name)
    except (ssl.SSLError, ConnectionError):
        return
    raise AssertionError("TLS accepted an unexpected peer")


def wait_for(check, child):
    until = time.monotonic() + 10
    while time.monotonic() < until:
        if child.poll() is not None:
            raise RuntimeError(f"server exited with {child.returncode}")
        try:
            if check():
                return
        except (ssl.SSLError, ConnectionError):
            pass
        time.sleep(0.05)
    raise AssertionError("timed out waiting for TLS configuration")


@contextmanager
def server(exe, root, mtls):
    resp, native = port(), port()
    while resp == native:
        native = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{resp}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_TLS_CERT=str(root / "active.crt"), RIVET_TLS_KEY=str(root / "active.key"))
    if mtls:
        env["RIVET_TLS_CLIENT_CA"] = str(root / "active-ca.crt")
    logfile = root / "server.log"
    with logfile.open("wb") as log:
        child = subprocess.Popen([exe], env=env, stderr=log)
        try:
            wait_for(lambda: b"ready." in logfile.read_bytes(), child)
            yield child, resp, native
        finally:
            child.terminate()
            child.wait(10)


def replace(root, old, active):
    tmp = root / (active + ".new")
    shutil.copyfile(root / old, tmp)
    tmp.replace(root / active)


def verify(exe, cli, openssl):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        generate(openssl, root)
        replace(root, "server-a.crt", "active.crt")
        replace(root, "server-a.key", "active.key")
        replace(root, "client-ca-a.crt", "active-ca.crt")
        env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
        env.update(RIVET_REDIS_BIND="127.0.0.1:0", RIVET_NATIVE_BIND="127.0.0.1:0",
                   RIVET_TLS_CERT=str(root / "server-a.crt"), RIVET_TLS_KEY=str(root / "server-b.key"))
        startup = subprocess.run([exe], env=env, capture_output=True, timeout=5)
        assert startup.returncode != 0 and b"ready." not in startup.stderr
        anonymous, a, b = tls_context(root), tls_context(root, "client-a"), tls_context(root, "client-b")
        with server(exe, root, False) as (_, resp, native):
            roundtrip(anonymous, resp)
            roundtrip(anonymous, native, True)
            must_reject(anonymous, resp, name="wrong.example")
            for address, is_native in ((resp, False), (native, True)):
                with socket.create_connection(("127.0.0.1", address), 2) as sock:
                    sock.sendall(b"RVT\x01\x01\x00\x00" if is_native else b"*1\r\n$4\r\nPING\r\n")
                    try:
                        response = sock.recv(32)
                    except ConnectionError:
                        response = b""
                    assert b"PONG" not in response
        with (
            server(exe, root, True) as (child, resp, native),
            ThreadPoolExecutor(max_workers=1) as persistent_client,
            persistent_client.submit(connect, a, resp).result() as existing,
        ):
            persistent_client.submit(ping, existing).result()
            first = roundtrip(a, native, True)
            for address, is_native in ((resp, False), (native, True)):
                must_reject(anonymous, address, is_native)
                must_reject(b, address, is_native)
            replace(root, "server-b.crt", "active.crt")
            wait_for(lambda: b"TLS reload failed" in (root / "server.log").read_bytes(), child)
            assert first == roundtrip(a, resp)
            assert first == roundtrip(a, native, True)
            replace(root, "server-b.key", "active.key")
            replace(root, "client-ca-b.crt", "active-ca.crt")
            second = ssl.PEM_cert_to_DER_cert((root / "server-b.crt").read_text())
            wait_for(lambda: roundtrip(b, resp) == second, child)
            assert roundtrip(b, native, True) == second
            must_reject(a, resp)
            must_reject(a, native, True)
            persistent_client.submit(ping, existing).result()
            (root / "active-ca.crt").write_text("invalid CA bundle")
            wait_for(lambda: b"missing PEM certificate" in (root / "server.log").read_bytes(), child)
            assert roundtrip(b, resp) == second
            must_reject(anonymous, native, True)
            clean = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
            result = subprocess.run([cli, "--addr", f"127.0.0.1:{native}", "--tls-ca", root / "server-ca.crt",
                                     "--tls-cert", root / "client-b.crt", "--tls-key", root / "client-b.key",
                                     "PING"], capture_output=True, check=True, timeout=5, env=clean)
            assert result.stdout.strip() == b"PONG"
    print("TLS and mTLS passed on RESP and RVT/1, including live identity and trust rotation")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--cli", type=Path, required=True)
    p.add_argument("--openssl", default="openssl")
    args = p.parse_args()
    verify(args.server.resolve(), args.cli.resolve(), args.openssl)
