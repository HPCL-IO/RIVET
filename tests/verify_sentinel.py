"""Fail over three RIVET processes through three stock Redis Sentinels in one isolated pod."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

import redis
from verify_network import wait_for


def verify(runtime, image, reference, root):
    pod = "rivet-sentinel-" + secrets.token_hex(5)
    secret = secrets.token_hex(20)
    env = dict(os.environ, RIVET_PASSWORD=secret)
    def cli(*args):
        return subprocess.check_output([runtime, *map(str, args)], text=True, env=env).strip()
    listeners = (6379, 6381, 6383, 26379)
    ports = [arg for p in listeners for arg in ("-p", f"127.0.0.1::{p}")]
    cli("pod", "create", "--name", pod, *ports)
    try:
        infra = cli("pod", "inspect", "--format", "{{.InfraContainerID}}", pod)
        nodes = {}
        for index, port in enumerate(listeners[:3]):
            name = f"{pod}-r{index}"
            directory = root / f"node{index}"
            directory.mkdir()
            settings = ["-e", "RIVET_PASSWORD", "-e", f"RIVET_REDIS_BIND=0.0.0.0:{port}",
                        "-e", f"RIVET_NATIVE_BIND=127.0.0.1:{port+1}", "-e", "RIVET_CONFIG=/state/runtime.conf",
                        "-e", "RIVET_JOURNAL=/state/data.journal"]
            if index:
                settings.extend(("-e", "RIVET_REPLICAOF=127.0.0.1:6379"))
            cli("run", "-d", "--name", name, "--pod", pod, *settings, "-v", f"{directory}:/state", image)
            nodes[port] = name
        addresses = {port: int(cli("port", infra, f"{port}/tcp").split(":")[-1]) for port in listeners}
        for i in range(3):
            path = root / f"sentinel{i}"
            path.mkdir()
            settings = [
                "bind 0.0.0.0",
                f"port {26379+i}",
                f"requirepass {secret}",
                "sentinel monitor cluster 127.0.0.1 6379 2",
                f"sentinel auth-pass cluster {secret}",
                "sentinel down-after-milliseconds cluster 1200",
                "sentinel failover-timeout cluster 10000",
                "sentinel announce-ip 127.0.0.1",
                f"sentinel announce-port {26379+i}",
            ]
            (path / "sentinel.conf").write_text("\n".join(settings) + "\n", encoding="ascii")
            cli("run", "-d", "--name", f"{pod}-s{i}", "--pod", pod, "-v", f"{path}:/conf",
                "--entrypoint", "redis-server", reference, "/conf/sentinel.conf", "--sentinel")
        with ExitStack() as stack:
            clients = {p: stack.enter_context(redis.Redis(port=addresses[p], password=secret, protocol=2,
                                                          socket_timeout=5)) for p in listeners}
            sentinel = clients[26379]
            wait_for(lambda: len(sentinel.sentinel_slaves("cluster")) == 2 and
                     len(sentinel.sentinel_sentinels("cluster")) == 2, seconds=55)
            primary = clients[6379]
            baseline = primary.execute_command("RVREV")
            prior = primary.execute_command("RVREPL", "JOURNAL")
            primary.set("acknowledged", "present")
            assert primary.wait(2, 4000) == 2
            assert primary.execute_command("WAITAOF", 1, 2, 6000) == [1, 2]
            checkpoints = primary.execute_command("RVREPL", "JOURNAL", *prior)
            old_events = primary.execute_command("RVCHANGES", *baseline, 10)
            cli("kill", nodes[6379])
            def leader():
                addr = sentinel.sentinel_get_master_addr_by_name("cluster")
                return int(addr[1]) if addr and int(addr[1]) != 6379 else None
            wait_for(leader, seconds=60)
            promoted_port = leader()
            remaining = next(p for p in (6381, 6383) if p != promoted_port)
            promoted = clients[promoted_port]
            wait_for(lambda: promoted.info("replication")["role"] == "master")
            assert promoted.get("acknowledged") == b"present"
            carried = promoted.execute_command("RVREPL", "JOURNAL", *prior)
            assert carried[0] != prior[0] and carried[1:] == checkpoints[1:]
            assert promoted.execute_command("RVWAITREV", *checkpoints[:2], 500) == 1
            assert promoted.execute_command("RVCHANGES", *baseline, 10) == old_events
            old_end = old_events[-1][0]
            try:
                promoted.execute_command("RVCHANGES", baseline[0], old_end, 10)
            except redis.ResponseError as e:
                kind, db_epoch, db_revision = str(e).split()
                assert kind == "HISTORY" and int(db_revision) == old_end
            else:
                raise AssertionError("missing database cursor handoff")
            promoted.set("after-failover", "yes")
            assert promoted.execute_command("RVCHANGES", db_epoch, old_end, 10) == [
                [old_end + 1, b"after-failover", b"yes"]
            ]
            first = promoted.execute_command("RVREPL", "JOURNAL", *carried[:2])
            assert first[1] == carried[1] + 1
            assert first[2][2] == [[0, b"after-failover", b"string", b"yes", None]]
            wait_for(lambda: clients[remaining].get("after-failover") == b"yes", seconds=35)
            cli("start", nodes[6379])
            wait_for(lambda: clients[6379].get("after-failover") == b"yes", seconds=45)
            assert promoted.wait(2, 5000) == 2
            promoted_file = root / f"node{(promoted_port - 6379) // 2}" / "runtime.conf"
            assert "replicaof no one" in promoted_file.read_text()
            cli("restart", nodes[promoted_port])
            wait_for(lambda: promoted.info("replication")["role"] == "master", seconds=15)
            assert promoted.get("after-failover") == b"yes"
        print(f"{reference}: three Sentinels elected a new primary, reparented both replicas and preserved the promoted role across restart")
    except Exception:
        for suffix in ("s0", "r0", "r1", "r2"):
            subprocess.run([runtime, "logs", "--tail", "18", f"{pod}-{suffix}"], check=False)
        raise
    finally:
        cli("pod", "rm", "-f", pod)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runtime", default="podman")
    parser.add_argument("--rivet-image", required=True)
    parser.add_argument("--sentinel-image", default="docker.io/library/redis:8.10")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.runtime, args.rivet_image, args.sentinel_image, Path(tmp))
