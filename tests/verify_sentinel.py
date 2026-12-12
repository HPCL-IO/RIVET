"""Fail over three RIVET processes through three stock Redis Sentinels in a private pod or on loopback."""
import argparse
import os
import secrets
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

import redis
from verify_cdc import checkpoint_election, destination_arguments
from verify_network import port as free_port
from verify_network import process, wait_for


def election(root, addresses, advertised, secret, control, cdc=None, runtime=None):
    listeners = (6379, 6381, 6383, 26379, 26380, 26381)
    with ExitStack() as stack:
        clients = {p: stack.enter_context(redis.Redis(host="127.0.0.1", port=addresses[p], password=secret, protocol=2,
                                                      socket_timeout=5)) for p in listeners}
        sentinel = clients[26379]
        wait_for(lambda: len(sentinel.sentinel_slaves("cluster")) == 2 and
                 len(sentinel.sentinel_sentinels("cluster")) == 2, seconds=55)
        wait_for(lambda: all(clients[p].ping() for p in listeners[:3]), seconds=25)
        resume = checkpoint_election(stack, runtime, cdc, root, secret, addresses[6380]) if cdc else None
        primary = clients[6379]
        baseline = primary.execute_command("RVREV")
        prior = primary.execute_command("RVREPL", "JOURNAL")
        primary.set("acknowledged", "present")
        assert primary.wait(2, 4000) == 2
        assert primary.execute_command("WAITAOF", 1, 2, 6000) == [1, 2]
        checkpoints = primary.execute_command("RVREPL", "JOURNAL", *prior)
        old_events = primary.execute_command("RVCHANGES", *baseline, 10)
        control("kill", 6379)
        promoted_port = None

        def elected_primary():
            nonlocal promoted_port
            votes = [clients[p].sentinel_get_master_addr_by_name("cluster") for p in listeners[3:]]
            for candidate in (6381, 6383):
                count = sum(1 for addr in votes if addr and int(addr[1]) == advertised[candidate])
                if count >= 2 and clients[candidate].info("replication")["role"] == "master":
                    promoted_port = candidate
                    return True
            return False

        wait_for(elected_primary, seconds=60)
        remaining = next(p for p in (6381, 6383) if p != promoted_port)
        promoted = clients[promoted_port]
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
        if resume is not None:
            resume(addresses[promoted_port + 1])
        control("start", 6379)
        wait_for(lambda: clients[6379].get("after-failover") == b"yes", seconds=45)
        assert promoted.wait(2, 5000) == 2
        promoted_file = root / f"node{(promoted_port - 6379) // 2}" / "runtime.conf"
        assert "replicaof no one" in promoted_file.read_text()
        control("restart", promoted_port)
        wait_for(lambda: promoted.info("replication")["role"] == "master", seconds=15)
        assert promoted.get("after-failover") == b"yes"

def local_election(root, server, reference):
    addresses = {}
    for number in (6379, 6380, 6381, 6382, 6383, 6384, 26379, 26380, 26381):
        selected = free_port()
        while selected in addresses.values():
            selected = free_port()
        addresses[number] = selected
    secret = secrets.token_hex(20)
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_PASSWORD=secret, RIVET_REDIS_COMPAT="8.0")
    nodes = {}
    with ExitStack() as stack:
        def control(action, number):
            if action in ("kill", "restart"):
                nodes[number].kill()
                nodes[number].wait(10)
            if action in ("start", "restart"):
                state = root / f"node{(number - 6379) // 2}"
                state.mkdir(exist_ok=True)
                settings = dict(env, RIVET_REDIS_BIND=f"127.0.0.1:{addresses[number]}",
                                RIVET_NATIVE_BIND=f"127.0.0.1:{addresses[number + 1]}",
                                RIVET_CONFIG=str(state / "runtime.conf"),
                                RIVET_JOURNAL=str(state / "data.journal"))
                if number != 6379:
                    settings["RIVET_REPLICAOF"] = f"127.0.0.1:{addresses[6379]}"
                nodes[number] = stack.enter_context(process(server, [], settings, state / "node.log"))

        for number in (6379, 6381, 6383):
            control("start", number)
        for number in (26379, 26380, 26381):
            path = root / str(number)
            path.mkdir()
            config = path / "sentinel.conf"
            config.write_text("\n".join([
                "bind 127.0.0.1", f"port {addresses[number]}", f"dir \"{path.as_posix()}\"",
                f"requirepass {secret}", f"sentinel monitor cluster 127.0.0.1 {addresses[6379]} 2",
                f"sentinel auth-pass cluster {secret}", "sentinel down-after-milliseconds cluster 1200",
                "sentinel failover-timeout cluster 10000", "sentinel announce-ip 127.0.0.1",
                f"sentinel announce-port {addresses[number]}",
            ]) + "\n", encoding="utf-8")
            stack.enter_context(process(reference, [str(config), "--sentinel"], os.environ, path / "server.log"))
        election(root, addresses, addresses, secret, control)
    print("Three local Sentinels elected a primary, reparented both replicas and preserved the role across restart")


def verify(runtime, image, reference, root, cdc=None):
    pod = "rivet-sentinel-" + secrets.token_hex(5)
    secret = secrets.token_hex(20)
    env = dict(os.environ, RIVET_PASSWORD=secret)
    def cli(*args):
        return subprocess.check_output([runtime, *map(str, args)], text=True, env=env).strip()
    listeners = (6379, 6381, 6383, 26379, 26380, 26381)
    published = (*listeners, 6380, 6382, 6384) if cdc else listeners
    native_host = "0.0.0.0" if cdc else "127.0.0.1"
    addresses = {}
    for listener in published:
        selected = free_port()
        while selected in addresses.values():
            selected = free_port()
        addresses[listener] = selected
    ports = [arg for listener, host in addresses.items() for arg in ("-p", f"127.0.0.1:{host}:{listener}")]
    cli("pod", "create", "--name", pod, *ports)
    try:
        nodes = {}
        for index, port in enumerate(listeners[:3]):
            name = f"{pod}-r{index}"
            directory = root / f"node{index}"
            directory.mkdir()
            settings = ["-e", "RIVET_PASSWORD", "-e", f"RIVET_REDIS_BIND=0.0.0.0:{port}",
                        "-e", f"RIVET_NATIVE_BIND={native_host}:{port+1}", "-e", "RIVET_CONFIG=/state/runtime.conf",
                        "-e", "RIVET_JOURNAL=/state/data.journal"]
            if index:
                settings.extend(("-e", "RIVET_REPLICAOF=127.0.0.1:6379"))
            cli("run", "-d", "--name", name, "--pod", pod, *settings, "-v", f"{directory}:/state", image)
            nodes[port] = name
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
        election(root, addresses, {p: p for p in listeners}, secret,
                 lambda action, number: cli(action, nodes[number]), cdc, runtime)
        print(f"{reference}: three Sentinels elected a new primary, reparented both replicas and preserved the promoted role across restart")
    except Exception:
        for suffix in ("s0", "s1", "s2", "r0", "r1", "r2"):
            subprocess.run([runtime, "logs", "--tail", "18", f"{pod}-{suffix}"], check=False)
        raise
    finally:
        cli("pod", "rm", "-f", pod)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runtime", default="podman")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rivet-image")
    mode.add_argument("--server", type=Path, help="run six local processes on loopback")
    parser.add_argument("--redis-server", default="redis-server")
    parser.add_argument("--sentinel-image", default="docker.io/library/redis:8.10")
    parser.add_argument("--cdc", action="store_true", help="verify all four CDC sinks across the Sentinel election")
    destination_arguments(parser)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        if args.server:
            if args.cdc:
                parser.error("CDC requires the container fixture")
            local_election(Path(tmp), args.server.resolve(), args.redis_server)
        else:
            verify(args.runtime, args.rivet_image, args.sentinel_image, Path(tmp), args if args.cdc else None)
