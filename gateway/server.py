"""Serve HTTP, WebSocket and gRPC clients against the RIVET native listener."""

import argparse
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, Header, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
from starlette.datastructures import Headers
import uvicorn

import rpc
from telemetry import request_context
from backend import (
    InputError,
    ServerError,
    binary,
    connect,
    credentials,
    execute,
    json_value,
    read_batch,
    transact,
)


class ArgumentList(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    args: list[str] = Field(
        default_factory=list,
        max_length=4096,
        description="Base64-encoded binary arguments",
    )


class Transaction(BaseModel):
    rollback: bool = True
    commands: list[ArgumentList] = Field(min_length=1, max_length=4096)


class HttpLimits:
    def __init__(self, app, max_bytes=24 << 20):
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = Headers(scope=scope)
        origin = headers.get("origin")
        if scope["method"] not in ("GET", "HEAD", "OPTIONS") and origin:
            try:
                same_host = urlsplit(origin).netloc == headers.get("host")
            except ValueError:
                same_host = False
            if not same_host:
                return await JSONResponse(
                    {"detail": "cross-origin request denied"}, 403
                )(scope, receive, send)
        with request_context(headers):
            if scope["method"] != "POST":
                return await self.app(scope, receive, send)
            length = headers.get("content-length")
            rejected = JSONResponse({"detail": "request exceeds size limit"}, 413)
            if length is not None and (
                len(length) > 18
                or not length.isascii()
                or not length.isdecimal()
                or int(length) > self.max_bytes
            ):
                return await rejected(scope, receive, send)
            body = bytearray()
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                chunk = message.get("body", b"")
                if len(body) + len(chunk) > self.max_bytes:
                    return await rejected(scope, receive, send)
                body.extend(chunk)
                if not message.get("more_body"):
                    break
            pending = True

            async def replay():
                nonlocal pending
                if pending:
                    pending = False
                    return {"type": "http.request", "body": bytes(body)}
                return await receive()

            await self.app(scope, replay, send)


def status(exc):
    msg = str(exc)
    if isinstance(exc, InputError):
        return 400, msg
    if isinstance(exc, OSError):
        return 503, "upstream connection unavailable"
    if msg.startswith(("NOAUTH", "WRONGPASS")):
        return 401, msg
    if msg.startswith("NOPERM"):
        return 403, msg
    if msg.startswith(("STALE", "LAGGED", "EXECABORT")):
        return 409, msg
    return 422, msg


def create_app(args):
    @asynccontextmanager
    async def lifecycle(_):
        service = rpc.start(args.grpc, args.cert, args.key) if args.grpc else None
        try:
            yield
        finally:
            if service:
                service.stop(3).wait(4)

    app = FastAPI(title="RIVET Server API", version="1", lifespan=lifecycle)
    app.add_middleware(HttpLimits)

    for exc_type in (ServerError, InputError, OSError):

        async def failed(_, exc):
            code, message = status(exc)
            return JSONResponse(
                {"detail": message},
                code,
                headers={"WWW-Authenticate": 'Basic realm="RIVET"'}
                if code == 401
                else None,
            )

        app.add_exception_handler(exc_type, failed)

    @app.get("/", include_in_schema=False)
    def console():
        return FileResponse(Path(__file__).with_name("console.html"))

    @app.post("/v1/databases/{database}/execute")
    def command(
        database: int,
        body: ArgumentList,
        authorization: str | None = Header(default=None),
    ):
        """Execute one stateless command. Binary reply values use base64."""
        return json_value(
            execute(
                database,
                credentials(authorization),
                body.name,
                [binary(a) for a in body.args],
            )
        )

    @app.post("/v1/databases/{database}/transactions")
    def transaction(
        database: int,
        body: Transaction,
        authorization: str | None = Header(default=None),
    ):
        """Execute the batch on a single connection."""
        commands = [(c.name, [binary(a) for a in c.args]) for c in body.commands]
        return json_value(
            transact(database, credentials(authorization), commands, body.rollback)
        )

    @app.get("/v1/databases/{database}/snapshot")
    def snapshot(
        database: int,
        pattern: str = "*",
        authorization: str | None = Header(default=None),
    ):
        """Return a filtered snapshot and its starting cursor."""
        with connect(database, credentials(authorization)) as client:
            return read_batch(client, pattern.encode(), b"", 0).json()

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics(authorization: str | None = Header(default=None)):
        """Export numeric counters and gauges from the upstream server."""
        info = execute(0, credentials(authorization), "INFO", []).decode("ascii")
        fields = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)
        output = []
        for key, kind, name in [
            ("connected_clients", "gauge", "connected_clients"),
            ("blocked_clients", "gauge", "blocked_clients"),
            ("total_commands_processed", "counter", "commands_total"),
            ("total_connections_received", "counter", "connections_total"),
            ("evicted_keys", "counter", "evicted_keys_total"),
            ("used_memory", "gauge", "live_key_bytes"),
            ("maxmemory", "gauge", "maxmemory_bytes"),
            ("rivet_journal_revision", "gauge", "journal_revision"),
            ("rivet_journal_synced_revision", "gauge", "journal_synced_revision"),
            ("rdb_changes_since_last_save", "gauge", "changes_since_save"),
            ("uptime_in_seconds", "gauge", "uptime_seconds"),
        ]:
            if key in fields:
                output.extend(
                    [f"# TYPE rivet_{name} {kind}", f"rivet_{name} {int(fields[key])}"]
                )
        return PlainTextResponse(
            "\n".join(output) + "\n", media_type="text/plain; version=0.0.4"
        )

    @app.websocket("/v1/databases/{database}/watch")
    async def watch(
        ws: WebSocket,
        database: int,
        pattern: str = "*",
        epoch: str = "",
        revision: int = 0,
    ):
        origin = ws.headers.get("origin")
        if origin and urlsplit(origin).netloc != ws.headers.get("host"):
            await ws.close(code=1008)
            return
        await ws.accept()
        receiver = asyncio.create_task(ws.receive())
        try:
            auth = credentials(ws.headers.get("authorization"))
            if not epoch.isascii() or revision < 0:
                raise InputError("invalid cursor")
            cursor = epoch.encode()
            cm = connect(database, auth)
            client = await asyncio.to_thread(cm.__enter__)
            try:
                while True:
                    if receiver.done():
                        if receiver.result()["type"] == "websocket.disconnect":
                            break
                        receiver = asyncio.create_task(ws.receive())
                    batch = await asyncio.to_thread(
                        read_batch, client, pattern.encode(), cursor, revision
                    )
                    if batch.snapshot or batch.revision != revision or batch.epoch != cursor:
                        await ws.send_json(batch.json())
                    else:
                        await asyncio.wait([receiver], timeout=0.1)
                    cursor, revision = batch.epoch, batch.revision
            finally:
                await asyncio.to_thread(cm.__exit__, None, None, None)
        except (InputError, ServerError, OSError) as exc:
            _, msg = status(exc)
            await ws.send_json({"error": msg})
            await ws.close(code=1008)
        except WebSocketDisconnect:
            pass
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)

    return app


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--grpc", metavar="HOST:PORT")
    p.add_argument("--cert")
    p.add_argument("--key")
    args = p.parse_args()
    if bool(args.cert) != bool(args.key):
        p.error("--cert and --key must be supplied together")
    from telemetry import setup

    provider = setup()
    try:
        uvicorn.run(
            create_app(args),
            host=args.host,
            port=args.port,
            ssl_certfile=args.cert,
            ssl_keyfile=args.key,
            limit_concurrency=256,
            ws_max_size=16 << 20,
            access_log=False,
        )
    finally:
        if provider:
            provider.shutdown()


if __name__ == "__main__":
    main()
