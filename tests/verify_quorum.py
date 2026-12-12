"""Partition a real three-member etcd Raft group and verify committed RIVET writes."""

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import redis
from verify_network import port, process, wait_for


def verify(runtime, image, server, root):
    prefix = "rivet-quorum-" + secrets.token_hex(5)
    front, peers = prefix + "-clients", prefix + "-peers"
    names = [prefix + "-" + str(i) for i in range(3)]
    aliases = [n + "-raft" for n in names]
    listeners = [port() for _ in names]
    urls = ["http://127.0.0.1:" + str(p) for p in listeners]

    def cli(*args):
        return subprocess.check_output([runtime, *args], text=True).strip()

    def status(i):
        req = urllib.request.Request(
            urls[i] + "/v3/maintenance/status",
            b"{}",
            {"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=1) as response:
                return json.load(response)
        except OSError:
            return {}

    def elect(indices):
        views = [(i, status(i)) for i in indices]
        for i, s in views:
            if (
                "header" in s
                and s.get("leader") == s["header"].get("member_id")
                and all(other.get("leader") == s["leader"] for _, other in views)
            ):
                return i + 1
        return 0

    def wait_election(indices, timeout=45):
        indices = list(indices)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            winner = elect(indices)
            if winner:
                return winner - 1
            time.sleep(0.1)
        states = {i: status(i) for i in indices}
        raise RuntimeError(f"election timeout for members {indices}: {states}")

    with ExitStack() as cleanup:
        for network in (front, peers):
            cli("network", "create", network)
            cleanup.callback(cli, "network", "rm", network)
        initial = ",".join(
            f"n{i}=http://{alias}:2380" for i, alias in enumerate(aliases)
        )
        for i, name in enumerate(names):
            cli(
                "create",
                "--name",
                name,
                "--network",
                front,
                "-p",
                f"127.0.0.1:{listeners[i]}:2379",
                image,
                "/usr/local/bin/etcd",
                "--name",
                f"n{i}",
                "--data-dir",
                "/tmp/raft-data",
                "--listen-client-urls",
                "http://0.0.0.0:2379",
                "--advertise-client-urls",
                urls[i],
                "--listen-peer-urls",
                "http://0.0.0.0:2380",
                "--initial-advertise-peer-urls",
                f"http://{aliases[i]}:2380",
                "--initial-cluster",
                initial,
                "--initial-cluster-token",
                prefix,
                "--heartbeat-interval",
                "80",
                "--election-timeout",
                "800",
                "--log-level",
                "error",
            )
            cleanup.callback(cli, "rm", "-f", name)
            cli("network", "connect", "--alias", aliases[i], peers, name)
        for name in names:
            cli("start", name)
        old = wait_election(range(3))
        majority = [i for i in range(3) if i != old]
        secret = secrets.token_hex(22)
        credentials = root / "worker-secret"
        credentials.write_text(secret)

        def gateway(label, url_list, stack):
            upstream, external = port(), port()
            env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
            env.update(
                RIVET_NATIVE_BIND=f"127.0.0.1:{upstream}",
                RIVET_REDIS_BIND=f"127.0.0.1:{port()}",
                RIVET_PASSWORD=secret,
                RIVET_QUORUM_WORKER="1",
            )
            stack.enter_context(
                process(server, [], env, root / (label + ".worker.log"))
            )
            etcd = [v for url in url_list for v in ["--etcd", url]]
            args = [
                Path(__file__).resolve().parents[1] / "ha" / "quorum.py",
                "--group",
                prefix,
                *etcd,
                "--worker-port",
                str(upstream),
                "--worker-password-file",
                credentials,
                "--port",
                str(external),
                "--etcd-timeout",
                "1",
            ]
            proc = stack.enter_context(
                process(sys.executable, args, os.environ, root / (label + ".log"))
            )
            client = stack.enter_context(
                redis.Redis(port=external, protocol=2, socket_timeout=12)
            )
            wait_for(client.ping, [proc])
            wait_for(lambda: client.execute_command("RVQUORUMREV"), [proc])
            return client

        joined = cleanup.enter_context(ExitStack())
        a = gateway("all", urls, joined)
        b = gateway("majority", [urls[i] for i in majority], joined)
        isolated = gateway("isolated", [urls[old]], joined)
        a.set("first", "acknowledged")
        original = a.execute_command("RVQUORUMREV")
        assert b.get("first") == b"acknowledged"
        with ThreadPoolExecutor(6) as pool:
            observed = list(
                pool.map(lambda i: (a if i % 2 else b).incr("counter"), range(60))
            )
        assert sorted(observed) == list(range(1, 61))
        with a.pipeline() as tx:
            tx.hset("hash", mapping={"a": "1", "b": "2"})
            tx.rpush("list", "one", "two")
            tx.execute()
        assert b.hgetall("hash") == {b"a": b"1", b"b": b"2"}
        b.execute_command("JSON.SET", "doc", "$", '{"v":4}')
        assert a.execute_command("JSON.GET", "doc", "$.v") == b"[4]"
        with a.client() as session:
            session.execute_command("MULTI", "ROLLBACK")
            session.execute_command("SET", "rolled", "no")
            session.execute_command("LPUSH", "first", "x")
            try:
                session.execute_command("EXEC")
            except redis.ResponseError:
                pass
            else:
                raise AssertionError("rollback transaction succeeded")
        assert not b.exists("rolled")
        old_ip = json.loads(cli("inspect", names[old]))[0]["NetworkSettings"][
            "Networks"
        ][peers]["IPAddress"]
        cli("network", "disconnect", peers, names[old])
        wait_election(majority)
        try:
            isolated.set("minority", "uncommitted")
        except (redis.ResponseError, redis.TimeoutError):
            pass
        else:
            raise AssertionError("isolated member acknowledged a write")
        b.set("majority", "committed")
        assert b.get("first") == b"acknowledged"
        cli(
            "network",
            "connect",
            "--alias",
            aliases[old],
            "--ip",
            old_ip,
            peers,
            names[old],
        )
        wait_election(range(3))
        assert (
            isolated.get("majority") == b"committed"
            and isolated.get("minority") is None
        )
        leader = elect(range(3)) - 1
        cli("kill", names[leader])
        survivors = [i for i in range(3) if i != leader]
        wait_election(survivors)
        joined.close()
        recovery = gateway("recovery", [urls[i] for i in survivors], cleanup)
        assert recovery.mget("first", "counter", "majority") == [
            b"acknowledged",
            b"60",
            b"committed",
        ]
        assert recovery.lrange("list", 0, -1) == [b"one", b"two"]
        assert recovery.execute_command("RVQUORUMREV")[0] == original[0]
        cli("start", names[leader])
        wait_election(range(3))
        print(
            "Raft leader isolation, minority refusal, majority progress, master crash, concurrent increments and empty-worker rebuild passed"
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", default="podman")
    p.add_argument("--image", default="quay.io/coreos/etcd:v3.6.5")
    p.add_argument("--server", type=Path, required=True)
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        verify(args.runtime, args.image, args.server.resolve(), Path(temp))
