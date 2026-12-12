import base64
from contextlib import contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import socket
import ssl
import sys
from opentelemetry import trace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "python"))
from rivet import Client, Cursor, ServerError


SESSION_COMMANDS = frozenset(
    "AUTH HELLO QUIT SELECT CLIENT MONITOR SUBSCRIBE PSUBSCRIBE SSUBSCRIBE "
    "UNSUBSCRIBE PUNSUBSCRIBE SUNSUBSCRIBE MULTI EXEC DISCARD WATCH UNWATCH".split()
)


class InputError(ValueError):
    pass


def binary(value):
    try:
        return base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise InputError("expected a base64 string") from exc


def b64(value):
    return base64.b64encode(value).decode("ascii")


def json_value(value):
    if isinstance(value, int) and abs(value) > (1 << 53) - 1:
        return {"integer": str(value)}
    if isinstance(value, bytes):
        return {"bytes": b64(value)}
    if isinstance(value, dict):
        return {"map": [[json_value(k), json_value(v)] for k, v in value.items()]}
    if isinstance(value, set):
        return {"set": [json_value(v) for v in sorted(value)]}
    if isinstance(value, list):
        return [json_value(v) for v in value]
    if isinstance(value, ServerError):
        return {"error": str(value)}
    return value


def credentials(header):
    if header is None:
        return None
    scheme, sep, token = header.partition(" ")
    if not sep or scheme.lower() != "basic":
        raise InputError("expected HTTP Basic credentials")
    user, sep, password = binary(token).partition(b":")
    if not sep:
        raise InputError("invalid HTTP Basic credentials")
    return user, password


@contextmanager
def connect(database, auth):
    if not 0 <= database < 16:
        raise InputError("database must be between 0 and 15")
    host = os.getenv("RIVET_GATEWAY_UPSTREAM_HOST", "127.0.0.1")
    port = int(os.getenv("RIVET_GATEWAY_UPSTREAM_PORT", "6380"))
    sock = socket.create_connection(
        (host, port), float(os.getenv("RIVET_GATEWAY_TIMEOUT", "10"))
    )
    try:
        if os.getenv("RIVET_GATEWAY_UPSTREAM_TLS") == "1":
            ctx = ssl.create_default_context(
                cafile=os.getenv("RIVET_GATEWAY_UPSTREAM_CA")
            )
            if cert := os.getenv("RIVET_GATEWAY_UPSTREAM_CERT"):
                ctx.load_cert_chain(cert, os.environ["RIVET_GATEWAY_UPSTREAM_KEY"])
            sock = ctx.wrap_socket(sock, server_hostname=host)
        with Client(sock) as client:
            if auth:
                client.call("AUTH", *auth)
            client.call("SELECT", str(database))
            yield client
    except EOFError as exc:
        raise OSError("upstream connection closed") from exc
    finally:
        sock.close()


def checked(name):
    if (
        not name
        or not name.isascii()
        or not all(c.isalnum() or c in "_-." for c in name)
    ):
        raise InputError("invalid command name")
    if name.upper() in SESSION_COMMANDS:
        raise InputError("this command requires a persistent protocol session")
    return name


def validate_frame(name, args):
    if len(args) > 4096 or 7 + len(name) + sum(4 + len(arg) for arg in args) > 16 << 20:
        raise InputError("command exceeds the native frame limit")


def execute(database, auth, name, args):
    name = checked(name)
    validate_frame(name, args)
    with (
        trace.get_tracer("rivet.gateway").start_as_current_span(
            "rivet.execute",
            attributes={
                "db.system.name": "rivet",
                "db.operation.name": name.upper(),
                "db.namespace": str(database),
            },
            record_exception=False,
        ) as span,
        connect(database, auth) as client,
    ):
        try:
            return client.call(name, *args)
        except ServerError:
            span.set_status(trace.StatusCode.ERROR)
            raise


def transact(database, auth, commands, rollback):
    if not 1 <= len(commands) <= 4096:
        raise InputError("expected between 1 and 4096 commands")
    for name, args in commands:
        checked(name)
        validate_frame(name, args)
    with (
        trace.get_tracer("rivet.gateway").start_as_current_span(
            "rivet.transaction",
            attributes={
                "db.system.name": "rivet",
                "db.namespace": str(database),
                "db.operation.batch.size": len(commands),
            },
            record_exception=False,
        ),
        connect(database, auth) as client,
    ):
        client.call("MULTI", *(["ROLLBACK"] if rollback else []))
        for name, args in commands:
            client.call(name, *args)
        return client.call("EXEC")


@dataclass
class Batch:
    snapshot: bool
    epoch: bytes
    revision: int
    changes: list

    def json(self):
        return {
            "snapshot": self.snapshot,
            "epoch": self.epoch.decode("ascii"),
            "revision": str(self.revision),
            "changes": [
                {"revision": str(rev), "key": b64(key), "value": json_value(value)}
                for rev, key, value in self.changes
            ],
        }


def read_batch(client, pattern, epoch, revision):
    if not epoch:
        epoch, revision, entries = client.call("RVSNAPSHOT", "MATCH", pattern)
        return Batch(
            True, epoch, revision, [(revision, k, v) for k, v in entries.items()]
        )
    cursor, rows = client.changes(Cursor(epoch, revision), 256, pattern)
    return Batch(False, cursor.epoch, cursor.revision, rows)
