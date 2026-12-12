"""Exchange active-active CRDT states over authenticated RVT/1 connections."""

import argparse
import json
import socket
import ssl
import sys
import time
from contextlib import ExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "python"))
from rivet import Client, ServerError


def connect(spec, directory):
    sock = socket.create_connection(
        (spec["host"], spec.get("port", 6380)), spec.get("timeout", 10)
    )
    try:
        if spec.get("tls") or spec.get("ca"):
            ca = directory / spec["ca"] if spec.get("ca") else None
            ctx = ssl.create_default_context(cafile=ca)
            if spec.get("cert"):
                ctx.load_cert_chain(directory / spec["cert"], directory / spec["key"])
            sock = ctx.wrap_socket(
                sock, server_hostname=spec.get("server_name", spec["host"])
            )
        client = Client(sock)
        if spec.get("password_file"):
            password = (directory / spec["password_file"]).read_bytes().rstrip(b"\r\n")
            client.call("AUTH", spec.get("user", "default"), password)
        return client
    except BaseException:
        sock.close()
        raise


def transfer(source, target, db, previous):
    source.call("SELECT", str(db))
    target.call("SELECT", str(db))
    sent = {}
    start = None
    while True:
        cursor = () if start is None else (start,)
        start, rows = source.call("RVCRDTPAGE", "128", *cursor)
        for key, revision in rows:
            if previous.get(key) != revision:
                try:
                    state = source.call("RVCRDTREAD", key, "EXPORT")
                except ServerError as error:
                    if str(error).startswith("WRONGTYPE"):
                        continue
                    raise
                if state is not None:
                    target.call("RVCRDT", key, "MERGE", state)
            sent[key] = revision
        if start is None:
            return sent


def run(path, once):
    cfg = json.loads(path.read_text(encoding="utf-8"))
    databases = cfg.get("databases", list(range(16)))
    interval = cfg.get("interval_seconds", 1)
    refresh = cfg.get("full_sync_seconds", 300)
    if (
        not databases
        or any(type(db) is not int or not 0 <= db < 16 for db in databases)
        or interval <= 0
        or refresh <= 0
    ):
        raise ValueError("invalid regional replication settings")
    failed = False
    while True:
        try:
            with ExitStack() as sockets:
                left = sockets.enter_context(connect(cfg["left"], path.parent))
                right = sockets.enter_context(connect(cfg["right"], path.parent))
                cache = {}
                full = time.monotonic() + refresh
                while True:
                    if time.monotonic() >= full:
                        cache.clear()
                        full = time.monotonic() + refresh
                    for direction, (source, target) in enumerate(
                        ((left, right), (right, left))
                    ):
                        for db in databases:
                            key = (direction, db)
                            cache[key] = transfer(
                                source, target, db, cache.get(key, {})
                            )
                    if failed:
                        print(
                            "Regional replication resumed", file=sys.stderr, flush=True
                        )
                        failed = False
                    if once:
                        return
                    time.sleep(interval)
        except (OSError, EOFError, ServerError) as error:
            if once:
                raise
            if not failed:
                print(
                    f"Regional replication interrupted: {error}",
                    file=sys.stderr,
                    flush=True,
                )
                failed = True
            time.sleep(min(interval, 5))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    run(args.config, args.once)
