"""Verify HTTP, gRPC, subscriptions, traces and the console against the same server."""

import argparse
import base64
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
import threading

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
import grpc
import httpx
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
import redis
from websockets.sync.client import connect
from verify_network import companion, port, process, wait_for

ROOT = Path(__file__).resolve().parents[1]


def proto_types():
    descriptors = descriptor_pb2.FileDescriptorSet.FromString(
        (ROOT / "gateway" / "rivet.desc").read_bytes()
    )
    file = descriptor_pool.DescriptorPool().Add(descriptors.file[0])
    return {
        name: message_factory.GetMessageClass(message)
        for name, message in file.message_types_by_name.items()
    }


def verify(args):
    types = proto_types()
    gateway = companion(args.server, "rivet-gateway")
    ports = set()
    while len(ports) < 4:
        ports.add(port())
    rp, np, hp, gp = ports
    traces = []

    class Collector(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = self.rfile.read(int(self.headers["Content-Length"]))
            if self.headers.get_content_type() == "application/json":
                for resource in json.loads(payload)["resourceSpans"]:
                    for scope in resource["scopeSpans"]:
                        traces.extend((s["name"], s["traceId"]) for s in scope["spans"])
            else:
                trace = ExportTraceServiceRequest.FromString(payload)
                traces.extend(
                    (s.name, s.trace_id.hex())
                    for r in trace.resource_spans
                    for group in r.scope_spans
                    for s in group.spans
                )
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
        threading.Thread(target=collector.serve_forever, daemon=True).start()
        stack.callback(collector.server_close)
        stack.callback(collector.shutdown)
        root = Path(tmp)
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
            RIVET_PASSWORD="test-password",
            RIVET_GATEWAY_UPSTREAM_PORT=str(np),
            OTEL_BSP_SCHEDULE_DELAY="100",
            OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=f"http://127.0.0.1:{collector.server_port}/v1/traces",
        )
        server = stack.enter_context(process(args.server, [], env, root / "server.log"))
        upstream = stack.enter_context(
            redis.Redis(port=rp, password="test-password", protocol=2)
        )
        wait_for(upstream.ping, [server])
        gate = stack.enter_context(
            process(
                gateway,
                [
                    "--port",
                    str(hp),
                    "--grpc",
                    f"127.0.0.1:{gp}",
                ],
                env,
                root / "gateway.log",
            )
        )
        address = f"http://127.0.0.1:{hp}"
        api = stack.enter_context(
            httpx.Client(
                base_url=address, auth=("default", "test-password"), timeout=10
            )
        )

        def available():
            try:
                return api.get("/openapi.json").status_code == 200
            except httpx.ConnectError:
                return False

        wait_for(available, [gate], 30)
        assert (
            "/v1/databases/{database}/execute"
            in api.get("/openapi.json").json()["paths"]
        )
        auth64 = base64.b64encode(b"default:test-password").decode()
        meta = (("authorization", "Basic " + auth64),)
        channel = stack.enter_context(grpc.insecure_channel(f"127.0.0.1:{gp}"))
        call = channel.unary_unary(
            "/rivet.v1.Store/Execute",
            request_serializer=lambda r: r.SerializeToString(),
            response_deserializer=types["Value"].FromString,
        )
        watch = channel.unary_stream(
            "/rivet.v1.Store/Watch",
            request_serializer=lambda r: r.SerializeToString(),
            response_deserializer=types["ChangeBatch"].FromString,
        )

        def command(name, *a):
            return {"name": name, "args": [base64.b64encode(x).decode() for x in a]}

        route = "/v1/databases/0/execute"
        parent = "1234567890abcdef1234567890abcdef"
        traceparent = f"00-{parent}-abcdef1234567890-01"
        assert (
            api.post(
                route,
                headers={"origin": "https://elsewhere.invalid"},
                json=command("GET", b"k"),
            ).status_code
            == 403
        )
        assert (
            api.post(
                route,
                content=(b"x" * (1 << 20) for _ in range(25)),
                headers={"content-type": "application/json"},
            ).status_code
            == 413
        )
        assert api.post(
            route, json=command("SET", b"maximum", b"9007199254740991")
        ).is_success
        assert api.post(route, json=command("INCR", b"maximum")).json() == {
            "integer": "9007199254740992"
        }
        assert httpx.post(address + route, json=command("GET", b"k")).status_code == 401
        assert (
            api.post(
                route,
                json=command("SET", b"test:key", b"\x00\xff"),
                headers={"traceparent": traceparent},
            ).json()
            == "OK"
        )
        assert (
            call(
                types["Command"](name="GET", args=[b"test:key"]),
                timeout=5,
                metadata=meta,
            ).bulk
            == b"\x00\xff"
        )
        with connect(
            f"ws://127.0.0.1:{hp}/v1/databases/0/watch?pattern=test:*",
            additional_headers={"Authorization": "Basic " + auth64},
            open_timeout=5,
        ) as stream:
            first = json.loads(stream.recv(timeout=5))
            assert first["snapshot"] and first["changes"][0]["value"] == {
                "bytes": "AP8="
            }
            iterator = watch(
                types["WatchRequest"](
                    pattern=b"test:*",
                    epoch=first["epoch"].encode(),
                    revision=int(first["revision"]),
                ),
                metadata=meta,
                timeout=10,
            )
            call(
                types["Command"](name="SET", args=[b"test:key", b"new"]),
                timeout=5,
                metadata=meta,
            )
            row = next(iterator)
            assert not row.snapshot and row.changes[0].value.bulk == b"new"
            iterator.cancel()
            assert json.loads(stream.recv(timeout=5))["changes"][0]["value"] == {
                "bytes": "bmV3"
            }
        failure = api.post(
            "/v1/databases/0/transactions",
            json={
                "commands": [
                    command("SET", b"test:key", b"invalid"),
                    command("INCR", b"test:key"),
                ]
            },
        )
        assert failure.status_code == 409 and upstream.get("test:key") == b"new"
        assert "rivet_commands_total" in api.get("/metrics").text
        wait_for(lambda: ("rivet.execute", parent) in traces, [gate])
        if args.browser:
            from playwright.sync_api import sync_playwright

            with sync_playwright() as browser:
                chrome = browser.chromium.launch(
                    executable_path=str(args.browser), headless=True
                )
                try:
                    page = chrome.new_page(
                        http_credentials={
                            "username": "default",
                            "password": "test-password",
                        }
                    )
                    page.goto(address)
                    page.get_by_role("button", name="test:key").click()
                    page.get_by_label("String value").fill("console")
                    page.get_by_role("button", name="Save value").click()
                    page.get_by_text("Value saved.").wait_for()
                    assert upstream.get("test:key") == b"console"
                    page.set_viewport_size({"width": 390, "height": 844})
                    assert page.evaluate(
                        "document.documentElement.scrollWidth <= innerWidth"
                    )
                    page.get_by_role("button", name="Metrics", exact=True).click()
                    page.get_by_text("rivet_commands_total").wait_for()
                finally:
                    chrome.close()
        print(
            "HTTP/OpenAPI, auth, gRPC, WebSocket cursor replay, rollback, Prometheus and OTLP verified"
            + ("; console edit and mobile layout passed" if args.browser else "")
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--browser", type=Path)
    verify(p.parse_args())
