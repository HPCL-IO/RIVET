"""Forward a RIVET revision feed to a webhook, PostgreSQL, Kafka or NATS JetStream."""

import argparse
import asyncio
import base64
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import ssl
import sys
import time
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "python"))
from rivet import Client, Cursor, Lagged


def encoded(value):
    return base64.b64encode(value).decode("ascii")


def wire_value(value):
    if isinstance(value, bytes):
        return {"bytes": encoded(value)}
    if isinstance(value, dict):
        return {"map": [[encoded(k), wire_value(v)] for k, v in sorted(value.items())]}
    if isinstance(value, set):
        return {"set": [wire_value(v) for v in sorted(value)]}
    if isinstance(value, list):
        return [wire_value(v) for v in value]
    return value


def connection(args, endpoint):
    sock = socket.create_connection(endpoint, timeout=args.timeout)
    try:
        if args.tls:
            ctx = ssl.create_default_context(cafile=args.ca)
            if args.cert:
                ctx.load_cert_chain(args.cert, args.key)
            sock = ctx.wrap_socket(sock, server_hostname=endpoint[0])
        client = Client(sock)
        password = os.getenv("RIVET_CDC_PASSWORD")
        if password is not None:
            client.call("AUTH", args.user, password)
        client.call("SELECT", str(args.db))
        return client
    except BaseException:
        sock.close()
        raise


def sink(args, stack):
    target = os.environ["RIVET_CDC_TARGET"]
    if args.sink == "webhook":

        def post(event, data):
            headers = {
                "Content-Type": "application/json",
                "Idempotency-Key": event["id"],
            }
            if token := os.getenv("RIVET_CDC_BEARER"):
                headers["Authorization"] = "Bearer " + token
            with urlopen(
                Request(target, data=data, headers=headers, method="POST"),
                timeout=args.timeout,
            ) as response:
                if not 200 <= response.status < 300:
                    raise RuntimeError(f"webhook returned HTTP {response.status}")

        return post
    if args.sink == "postgres":
        import psycopg

        db = stack.enter_context(
            psycopg.connect(target, autocommit=True, connect_timeout=int(args.timeout))
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS rivet_changes (id text PRIMARY KEY, source text NOT NULL, "
            "received_order bigint GENERATED ALWAYS AS IDENTITY, event jsonb NOT NULL)"
        )

        def insert(event, data):
            db.execute(
                "INSERT INTO rivet_changes(id,source,event) VALUES(%s,%s,%s::jsonb) ON CONFLICT(id) DO NOTHING",
                (event["id"], args.source, data.decode("utf-8")),
            )

        return insert
    if args.sink == "kafka":
        from confluent_kafka import Producer

        config = json.loads(os.getenv("RIVET_CDC_KAFKA_CONFIG", "{}"))
        config.update(
            {
                "bootstrap.servers": target,
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": int(args.timeout * 1000),
            }
        )
        producer = Producer(config)

        def publish(event, data):
            outcome = []
            producer.produce(
                args.topic,
                key=args.source.encode(),
                value=data,
                on_delivery=lambda error, _: outcome.append(error),
            )
            if producer.flush(args.timeout) or outcome != [None]:
                raise RuntimeError(f"Kafka delivery unconfirmed: {outcome}")

        return publish
    import nats

    loop = stack.enter_context(asyncio.Runner())
    conn = loop.run(nats.connect(target, connect_timeout=args.timeout))
    stack.callback(lambda: loop.run(conn.close()))
    stream = conn.jetstream(timeout=args.timeout)

    def publish(event, data):
        loop.run(
            stream.publish(
                args.topic,
                data,
                headers={"Nats-Msg-Id": event["id"]},
                timeout=args.timeout,
            )
        )

    return publish


def advance(args, db, client, send, identity):
    def emit(epoch, revision, kind, key=None, value=None):
        event = {
            "source": args.source,
            "database": args.db,
            "pattern": args.pattern,
            "epoch": epoch.decode("ascii"),
            "revision": revision,
            "kind": kind,
        }
        if key is not None:
            event["key"] = encoded(key)
            event["value"] = wire_value(value)
        token = json.dumps(
            [
                args.source,
                args.db,
                args.pattern,
                event["epoch"],
                revision,
                kind,
                event.get("key"),
            ],
            separators=(",", ":"),
        ).encode()
        event["id"] = hashlib.sha256(token).hexdigest()
        send(event, json.dumps(event, separators=(",", ":"), allow_nan=False).encode())

    db.execute("BEGIN IMMEDIATE")
    try:
        record = db.execute(
            "SELECT identity,epoch,revision FROM checkpoint WHERE slot=1"
        ).fetchone()
        if record and record[0] != identity:
            raise ValueError(
                "checkpoint belongs to another source, filter or destination"
            )
        if record:
            _, epoch, previous = record
            try:
                cursor, rows = read_source(
                    client.changes, Cursor(epoch, previous), args.batch, args.pattern
                )
                epoch, revision = cursor.epoch, cursor.revision
            except Lagged:
                if not args.resnapshot:
                    raise
                record = None
            else:
                for rev, key, value in rows:
                    emit(epoch, rev, "delete" if value is None else "put", key, value)
        if not record:
            epoch, revision, values = read_source(
                client.call, "RVSNAPSHOT", "MATCH", args.pattern
            )
            emit(epoch, revision, "snapshot_begin")
            for key, value in sorted(values.items()):
                emit(epoch, revision, "snapshot_row", key, value)
            emit(epoch, revision, "snapshot_end")
        db.execute(
            "INSERT OR REPLACE INTO checkpoint VALUES (1,?,?,?)",
            (identity, epoch, revision),
        )
        db.commit()
        return not record or revision != previous
    except BaseException:
        db.rollback()
        raise


def digest(parts):
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()


def endpoint(value):
    host, separator, port = value.rpartition(":")
    if not separator or not host or not port.isdecimal() or not 0 < int(port) <= 65535:
        raise argparse.ArgumentTypeError("expected host:port")
    return host.strip("[]"), int(port)


class SourceUnavailable(ConnectionError):
    pass


def read_source(fn, *args):
    try:
        return fn(*args)
    except (OSError, EOFError) as error:
        raise SourceUnavailable("source connection closed") from error


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("sink", choices=["webhook", "postgres", "kafka", "nats"])
    p.add_argument("--checkpoint", required=True, type=Path)
    p.add_argument("--source", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6380)
    p.add_argument(
        "--alternate", action="append", default=[], type=endpoint, metavar="HOST:PORT"
    )
    p.add_argument("--db", type=int, choices=range(16), default=0)
    p.add_argument("--user", default="default")
    p.add_argument("--pattern", default="*")
    p.add_argument("--topic", default="rivet.changes")
    p.add_argument("--batch", type=int, default=256)
    p.add_argument("--timeout", type=float, default=10)
    p.add_argument("--poll", type=float, default=0.25)
    p.add_argument("--once", action="store_true")
    p.add_argument("--resnapshot", action="store_true")
    p.add_argument("--tls", action="store_true")
    p.add_argument("--ca")
    p.add_argument("--cert")
    p.add_argument("--key")
    args = p.parse_args()
    if not 1 <= args.batch <= 4096 or args.timeout < 1 or args.poll <= 0:
        p.error(
            "batch must be 1..4096, timeout at least 1 second and poll interval positive"
        )
    if not os.getenv("RIVET_CDC_TARGET"):
        p.error(
            "set RIVET_CDC_TARGET to the destination URL or Kafka bootstrap servers"
        )
    endpoints = list(dict.fromkeys([(args.host, args.port), *args.alternate]))
    tail = [args.db, args.pattern, args.topic, os.environ["RIVET_CDC_TARGET"]]
    identity = digest(["rivet-cdc-2", args.sink, args.source, *tail])
    with ExitStack() as stack:
        db = sqlite3.connect(
            args.checkpoint, timeout=args.timeout, isolation_level=None
        )
        stack.callback(db.close)
        db.execute(
            "CREATE TABLE IF NOT EXISTS checkpoint(slot INTEGER PRIMARY KEY CHECK(slot=1), identity TEXT, epoch BLOB, revision INTEGER)"
        )
        for host, port in endpoints:
            legacy = digest([args.sink, args.source, host, port, *tail])
            db.execute(
                "UPDATE checkpoint SET identity=? WHERE slot=1 AND identity=?",
                (identity, legacy),
            )
        send = sink(args, stack)
        while True:
            for address in endpoints:
                try:
                    client = connection(args, address)
                except (OSError, EOFError):
                    continue
                with client:
                    while True:
                        try:
                            if (
                                len(endpoints) > 1
                                and read_source(client.call, "ROLE")[0] != b"master"
                            ):
                                break
                            changed = advance(args, db, client, send, identity)
                        except SourceUnavailable:
                            break
                        if args.once:
                            return
                        if not changed:
                            time.sleep(args.poll)
            if args.once:
                raise ConnectionError("no available source")
            time.sleep(args.poll)


if __name__ == "__main__":
    main()
