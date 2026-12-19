"""Run CDC sinks against disposable destinations and verify acknowledged records."""

import argparse
import asyncio
import base64
import json
import os
import subprocess
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import redis
from verify_network import companion, port, process, wait_for


def cdc_binary(server=None):
    reference = server or Path("rivet-server" + (".exe" if os.name == "nt" else ""))
    return companion(reference, "rivet-cdc")


@contextmanager
def container(runtime, image, hostport, internal, env, args):
    name = "rivet-cdc-test-" + uuid.uuid4().hex
    cmd = [
        runtime,
        "run",
        "-d",
        "--name",
        name,
        "-p",
        f"127.0.0.1:{hostport}:{internal}",
    ]
    for key, value in env.items():
        cmd.extend(["-e", f"{key}={value}"])
    try:
        subprocess.run(
            [*cmd, image, *args], check=True, stdout=subprocess.DEVNULL, timeout=120
        )
        yield
    finally:
        subprocess.run(
            [runtime, "rm", "-f", name],
            check=False,
            stdout=subprocess.DEVNULL,
            timeout=60,
        )


def destination(kind, stack, images, runtime):
    if kind == "webhook":
        events = []

        class Endpoint(BaseHTTPRequestHandler):
            def do_POST(self):
                event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert event["id"] == self.headers["Idempotency-Key"]
                events.append(event)
                self.send_response(204)
                self.end_headers()

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Endpoint)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stack.callback(server.server_close)
        stack.callback(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}/events", lambda: events
    hp = port()
    if kind == "postgres":
        import psycopg

        stack.enter_context(
            container(
                runtime,
                images.postgres,
                hp,
                5432,
                {"POSTGRES_HOST_AUTH_METHOD": "trust"},
                [],
            )
        )
        url = f"postgresql://postgres@127.0.0.1:{hp}/postgres"

        def open_db():
            try:
                return psycopg.connect(url, autocommit=True, connect_timeout=2)
            except psycopg.OperationalError:
                return None

        end = time.monotonic() + 60
        while not (conn := open_db()):
            if time.monotonic() > end:
                raise RuntimeError("PostgreSQL startup timed out")
            time.sleep(0.25)
        stack.callback(conn.close)
        return url, lambda: [
            r[0]
            for r in conn.execute(
                "SELECT event FROM rivet_changes ORDER BY received_order"
            )
        ]
    if kind == "nats":
        import nats

        stack.enter_context(container(runtime, images.nats, hp, 4222, {}, ["-js"]))
        loop = stack.enter_context(asyncio.Runner())
        url = f"nats://127.0.0.1:{hp}"
        c = loop.run(
            nats.connect(url, max_reconnect_attempts=8, reconnect_time_wait=0.25)
        )
        stack.callback(lambda: loop.run(c.close()))
        js = c.jetstream()
        loop.run(js.add_stream(name="EVENTS", subjects=["rivet.changes"]))

        async def read():
            count = (await js.stream_info("EVENTS")).state.messages
            return [
                json.loads((await js.get_msg("EVENTS", seq=i)).data)
                for i in range(1, count + 1)
            ]

        return url, lambda: loop.run(read())
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    target = f"127.0.0.1:{hp}"
    env = {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{target}",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
    }
    stack.enter_context(container(runtime, images.kafka, hp, 9092, env, []))
    admin = AdminClient({"bootstrap.servers": target})
    admin.create_topics(
        [NewTopic("rivet.changes", num_partitions=1, replication_factor=1)],
        request_timeout=60,
    )["rivet.changes"].result()

    def read():
        consumer = Consumer(
            {
                "bootstrap.servers": target,
                "group.id": uuid.uuid4().hex,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        try:
            consumer.subscribe(["rivet.changes"])
            records = []
            end = time.monotonic() + 30
            low, high = consumer.get_watermark_offsets(TopicPartition("rivet.changes", 0), timeout=10)
            while len(records) < high - low and time.monotonic() < end:
                row = consumer.poll(1)
                if row is not None:
                    assert not row.error(), row.error()
                    records.append(json.loads(row.value()))
            return records
        finally:
            consumer.close()

    return target, read


def verify(args):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        rp, np = port(), port()
        while np == rp:
            np = port()
        root = Path(tmp)
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
        )
        child = stack.enter_context(process(args.server, [], env, root / "rivet.log"))
        r = stack.enter_context(redis.Redis(port=rp, protocol=2))
        wait_for(r.ping, [child])
        target, read = destination(args.sink, stack, args, args.runtime)
        env["RIVET_CDC_TARGET"] = target
        cmd = [
            cdc_binary(args.server),
            args.sink,
            "--checkpoint",
            root / "checkpoint.sqlite",
            "--source",
            "test",
            "--port",
            str(np),
            "--once",
            "--pattern",
            "data:*",
            "--timeout",
            "15",
        ]
        r.hset("data:a", b"field", b"\xff")
        subprocess.run(cmd, env=env, check=True, timeout=45)
        r.set("outside", "skip")
        r.set("data:b", b"\x00")
        r.delete("data:a")
        subprocess.run(cmd, env=env, check=True, timeout=45)
        subprocess.run(cmd, env=env, check=True, timeout=45)
        ports = {rp, np}
        while len(ports) < 4:
            ports.add(port())
        backup_redis, backup_native = sorted(ports - {rp, np})
        backup_env = dict(
            env,
            RIVET_REDIS_BIND=f"127.0.0.1:{backup_redis}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{backup_native}",
            RIVET_REPLICAOF=f"127.0.0.1:{rp}",
        )
        replica = stack.enter_context(
            process(args.server, [], backup_env, root / "replica.log")
        )
        backup = stack.enter_context(redis.Redis(port=backup_redis, protocol=2))
        wait_for(lambda: backup.get("data:b") == b"\x00", [replica])
        r.set("data:retained", "before promotion")
        assert r.wait(1, 5000) == 1
        child.kill()
        child.wait(5)
        backup.execute_command("REPLICAOF", "NO", "ONE")
        backup.set("data:promoted", "after promotion")
        cmd.extend(["--alternate", f"127.0.0.1:{backup_native}"])
        for _ in range(3):
            subprocess.run(cmd, env=env, check=True, timeout=45)
        records = read()
        assert [e["kind"] for e in records] == [
            "snapshot_begin",
            "snapshot_row",
            "snapshot_end",
            "put",
            "delete",
            "put",
            "put",
        ], records
        assert records[1]["value"] == {"map": [["ZmllbGQ=", {"bytes": "/w=="}]]}
        assert records[3]["value"] == {"bytes": "AA=="}
        assert records[5]["epoch"] == records[4]["epoch"] != records[6]["epoch"]
        assert records[6]["revision"] == records[5]["revision"] + 1
        assert len({e["id"] for e in records}) == 7
        print(
            f"{args.sink}: snapshot, binary values, filtered writes, deletion, restart and source failover passed"
        )


def destination_arguments(parser):
    parser.add_argument("--postgres", default="docker.io/library/postgres:19.0-trixie")
    parser.add_argument("--nats", default="mirror.gcr.io/library/nats:2.11-alpine")
    parser.add_argument("--kafka", default="mirror.gcr.io/apache/kafka:4.0.1")


def checkpoint_election(stack, runtime, images, root, secret, original):
    binary = cdc_binary(getattr(images, "server", None))
    destinations = {
        kind: destination(kind, stack, images, runtime)
        for kind in ("webhook", "postgres", "kafka", "nats")
    }

    def deliver(alternate=None):
        def send(item):
            kind, (target, _) = item
            command = [
                binary,
                kind,
                "--checkpoint",
                root / f"{kind}.sqlite",
                "--source",
                "sentinel",
                "--once",
                "--timeout",
                "8",
                "--port",
                str(original),
            ]
            if alternate is not None:
                command.extend(["--alternate", f"127.0.0.1:{alternate}"])
            env = dict(os.environ, RIVET_CDC_PASSWORD=secret, RIVET_CDC_TARGET=target)
            subprocess.run(command, env=env, check=True, timeout=45)

        with ThreadPoolExecutor(len(destinations)) as pool:
            list(pool.map(send, destinations.items()))

    deliver()

    def resume(promoted):
        for _ in range(3):
            deliver(promoted)
        previous = None
        for kind, (_, read_records) in destinations.items():
            records = read_records()
            assert [r["kind"] for r in records] == [
                "snapshot_begin",
                "snapshot_end",
                "put",
                "put",
            ], kind
            assert [base64.b64decode(r["key"]) for r in records[2:]] == [
                b"acknowledged",
                b"after-failover",
            ], kind
            assert [base64.b64decode(r["value"]["bytes"]) for r in records[2:]] == [
                b"present",
                b"yes",
            ], kind
            assert len({r["id"] for r in records}) == 4, kind
            assert records[-2]["epoch"] != records[-1]["epoch"], kind
            assert records[-2]["revision"] + 1 == records[-1]["revision"], kind
            if previous is not None:
                assert records == previous, kind
            previous = records
            print(
                f"{kind}: identical deliveries across Sentinel promotion and connector restarts"
            )

    return resume


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument(
        "--sink", choices=["webhook", "postgres", "kafka", "nats"], required=True
    )
    p.add_argument("--runtime", default="podman")
    destination_arguments(p)
    verify(p.parse_args())
