"""Run RIVET with inherited Unix listeners and replace the serving executable."""
import argparse
import contextlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
from pathlib import Path


def address(value):
    host, port = value.rsplit(":", 1)
    host = host.strip("[]")
    return (socket.AF_INET6 if ":" in host else socket.AF_INET), (host, int(port))


def listener(value):
    family, endpoint = address(value)
    stream = socket.socket(family, socket.SOCK_STREAM)
    try:
        stream.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if family == socket.AF_INET6:
            stream.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
        stream.bind(endpoint)
        stream.listen(4096)
        return stream
    except BaseException:
        stream.close()
        raise


def stage(source, directory):
    source = Path(source).resolve(strict=True)
    if not source.is_file() or not os.access(source, os.X_OK):
        raise ValueError("candidate must be an executable file")
    with tempfile.NamedTemporaryFile(prefix="rivet-", dir=directory, delete=False) as copy:
        staged = Path(copy.name)
        with source.open("rb") as original:
            shutil.copyfileobj(original, copy)
    try:
        staged.chmod(0o700)
        version = subprocess.run([staged, "--version"], capture_output=True, timeout=15, check=True)
        if not version.stdout.startswith(b"rivet-server "):
            raise ValueError("candidate did not identify as rivet-server")
        return staged
    except BaseException:
        staged.unlink(missing_ok=True)
        raise


class Child:
    def __init__(self, binary, listeners, directory, grace, restore):
        self.binary = binary
        self.channel, inherited = socket.socketpair()
        self.channel.settimeout(120)
        descriptors = [s.fileno() for s in [*listeners, inherited]]
        env = dict(os.environ, RIVET_HANDOFF_FDS=",".join(map(str, descriptors)), RIVET_HANDOFF_DIR=str(directory),
                   RIVET_HANDOFF_DRAIN_MS=str(grace))
        for key, sock in zip(["RIVET_REDIS_BIND", "RIVET_NATIVE_BIND"], listeners):
            host, port, *_ = sock.getsockname()
            env[key] = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        if restore:
            env["RIVET_HANDOFF_RESTORE"] = "1"
        else:
            env.pop("RIVET_HANDOFF_RESTORE", None)
        try:
            manifest = directory / "sessions"
            if restore and manifest.exists() and json.loads(manifest.read_text())[1]:
                version = subprocess.run([binary, "--handoff-version"], capture_output=True, timeout=15)
                if version.returncode or version.stdout.strip() != b"2":
                    raise RuntimeError("candidate cannot restore established sessions")
            self.process = subprocess.Popen([binary], pass_fds=descriptors, env=env)
            inherited.close()
            if self.channel.recv(1) != b"R":
                raise RuntimeError("candidate exited before listener readiness")
        except BaseException:
            inherited.close()
            if hasattr(self, "process"):
                self.stop()
            else:
                self.channel.close()
            raise

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
        self.process.wait()
        self.channel.close()

    def drain(self):
        self.channel.settimeout(None)
        self.channel.sendall(b"D")
        answer = self.channel.recv(1)
        checkpointed = answer == b"P"
        if checkpointed:
            self.channel.sendall(b"Y")
            answer = self.channel.recv(1)
        if answer == b"B":
            return False
        if answer != b"A":
            raise RuntimeError("old process left without a handoff checkpoint")
        if not checkpointed:
            self.process.wait()
        self.channel.close()
        return True


def message(connection):
    with connection.makefile("rb") as stream:
        raw = stream.readline(8193)
    if len(raw) > 8192 or not raw.endswith(b"\n"):
        raise ValueError("invalid control message")
    return json.loads(raw)


def send(connection, value):
    connection.sendall(json.dumps(value).encode() + b"\n")


def supervise(binary, control, grace):
    if os.name != "posix":
        raise SystemExit("Unix descriptor inheritance is required")
    stop = False
    def finish(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGTERM, finish)
    signal.signal(signal.SIGINT, finish)
    with tempfile.TemporaryDirectory(prefix="rivet-handoff-") as work, contextlib.ExitStack() as stack:
        directory = Path(work)
        sockets = [stack.enter_context(listener(os.getenv(key, default))) for key, default in
                   [("RIVET_REDIS_BIND", "127.0.0.1:6379"), ("RIVET_NATIVE_BIND", "127.0.0.1:6380")]]
        admin = stack.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
        mask = os.umask(0o077)
        try:
            admin.bind(str(control))
        finally:
            os.umask(mask)
        inode = control.stat().st_ino
        def unlink_control():
            if control.exists() and control.stat().st_ino == inode:
                control.unlink()
        stack.callback(unlink_control)
        admin.listen(8)
        admin.settimeout(.25)
        child = Child(stage(binary, directory), sockets, directory, grace, False)
        relays = []
        try:
            while not stop:
                relays = [old for old in relays if old.process.poll() is None]
                if child.process.poll() is not None:
                    raise RuntimeError(f"server exited with status {child.process.returncode}")
                try:
                    connection, _ = admin.accept()
                except TimeoutError:
                    continue
                with connection:
                    connection.settimeout(15)
                    candidate = None
                    try:
                        req = message(connection)
                        if req == {"action": "status"}:
                            reply = {"ok": True, "pid": child.process.pid, "relay_processes": len(relays)}
                        elif req.get("action") == "replace" and isinstance(req.get("binary"), str):
                            candidate = stage(req["binary"], directory)
                            previous = child.binary
                            if not child.drain():
                                reply = {"ok": False, "detail": "server retained active sessions or could not checkpoint"}
                            else:
                                relays.append(child)
                                try:
                                    child = Child(candidate, sockets, directory, grace, True)
                                    candidate = None
                                    reply = {"ok": True, "pid": child.process.pid}
                                except Exception as error:
                                    child = Child(previous, sockets, directory, grace, True)
                                    reply = {"ok": False, "detail": f"previous executable restored: {error}", "pid": child.process.pid}
                                else:
                                    with contextlib.suppress(OSError):
                                        previous.unlink()
                        else:
                            raise ValueError("unknown control action")
                    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                        reply = {"ok": False, "detail": str(error)}
                    finally:
                        if candidate:
                            candidate.unlink(missing_ok=True)
                    try:
                        send(connection, reply)
                    except OSError:
                        pass
        finally:
            child.stop()
            for old in relays:
                if old.process.poll() is None:
                    old.process.kill()
                old.process.wait()


def main():
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ["serve", "replace", "status"]:
        sub = actions.add_parser(action)
        sub.add_argument("--control", type=Path, required=True)
        if action != "status":
            sub.add_argument("--binary", type=Path, required=True)
        if action == "serve":
            sub.add_argument("--drain-ms", type=int, default=1000)
    args = parser.parse_args()
    if args.action == "serve":
        if not 1 <= args.drain_ms <= 60000:
            parser.error("--drain-ms must be between 1 and 60000")
        supervise(args.binary, args.control.resolve(), args.drain_ms)
        return
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(300)
        connection.connect(str(args.control))
        payload = {"action": args.action}
        if args.action == "replace":
            payload["binary"] = str(args.binary.resolve())
        send(connection, payload)
        reply = message(connection)
        print(json.dumps(reply))
        if not reply.get("ok"):
            sys.exit(1)


if __name__ == "__main__":
    main()
