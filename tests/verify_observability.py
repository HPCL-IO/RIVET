"""Verify direct RESP and RVT metrics, trace export and argument redaction."""

import argparse
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import urllib.request

import redis
from verify_network import port, process, wait_for


def verify(server, collector=None):
    spans = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/v1/traces"
            assert self.headers["Content-Type"] == "application/json"
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            for resource in body["resourceSpans"]:
                assert (
                    resource["resource"]["attributes"][0]["value"]["stringValue"]
                    == "rivet-server"
                )
                for scope in resource["scopeSpans"]:
                    spans.extend(scope["spans"])
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        receiver = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
        threading.Thread(target=receiver.serve_forever, daemon=True).start()
        stack.callback(receiver.server_close)
        stack.callback(receiver.shutdown)
        ports = set()
        while len(ports) < 3:
            ports.add(port())
        rp, np, mp = ports
        endpoints = [f"http://127.0.0.1:{receiver.server_port}/v1/traces"]
        if collector:
            endpoints.append(collector)
        for endpoint in endpoints:
            with ExitStack() as run:
                env = dict(
                    os.environ,
                    RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
                    RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                    RIVET_METRICS_BIND=f"127.0.0.1:{mp}",
                    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=endpoint,
                )
                proc = run.enter_context(
                    process(server, [], env, Path(tmp) / "server.log")
                )
                c = run.enter_context(redis.Redis(port=rp, protocol=2))
                wait_for(c.ping, [proc], 30)
                assert c.set("private-key-token", "private-value-token")
                try:
                    c.execute_command("INCR", "private-key-token")
                except redis.ResponseError:
                    pass
                else:
                    raise AssertionError("INCR accepted non-numeric value")
                c3 = run.enter_context(redis.Redis(port=rp, protocol=3))
                assert c3.get("private-key-token") == b"private-value-token"
                with socket.create_connection(("127.0.0.1", np), 4) as native:
                    native.sendall(b"RVT\x01\x01\x00\x00")
                    with native.makefile("rb") as stream:
                        assert (
                            stream.read(5) == b"\x01\x00\x00\x00\x04"
                            and stream.read(4) == b"PONG"
                        )

                def scrape():
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{mp}/metrics", timeout=4
                    ) as r:
                        assert "version=0.0.4" in r.headers["Content-Type"]
                        return r.read().decode()

                metrics = scrape()
                for name, protocol in [
                    ("SET", "resp2"),
                    ("GET", "resp3"),
                    ("PING", "rvt1"),
                ]:
                    assert (
                        f'rivet_requests_total{{command="{name}",protocol="{protocol}"}} 1\n'
                        in metrics
                    ), metrics
                assert (
                    'rivet_request_errors_total{command="INCR",protocol="resp2"} 1\n'
                    in metrics
                )
                assert (
                    "private-key-token" not in metrics
                    and "private-value-token" not in metrics
                )
                if endpoint == endpoints[0]:
                    wait_for(
                        lambda: (
                            {"PING", "SET", "GET", "INCR"} <= {s["name"] for s in spans}
                        ),
                        [proc],
                    )
                    assert any(
                        s["name"] == "INCR" and s["status"]["code"] == 2 for s in spans
                    )
                    assert all(
                        len(bytes.fromhex(s["traceId"])) == 16
                        and len(bytes.fromhex(s["spanId"])) == 8
                        and int(s["endTimeUnixNano"]) >= int(s["startTimeUnixNano"])
                        for s in spans
                    )
                    assert "private-key-token" not in json.dumps(
                        spans
                    ) and "private-value-token" not in json.dumps(spans)
                else:
                    import time

                    time.sleep(0.5)
                    assert "rivet_trace_spans_dropped_total 0\n" in scrape()
    print(
        "Direct RESP2, RESP3 and RVT/1 request metrics, redaction and OTLP/HTTP traces passed."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--collector")
    opts = parser.parse_args()
    verify(opts.server.resolve(), opts.collector)
