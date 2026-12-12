"""Measure isolated Linux processes with a common stock RESP client."""

import argparse
import csv
import hashlib
import io
import json
import os
import platform
import resource
import signal
import socket
import statistics
import subprocess
import tempfile
import time
from contextlib import ExitStack, nullcontext
from datetime import datetime, timezone
from pathlib import Path


def cpu_list(value):
    return {int(n) for n in value.split(",")}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def cpu_topology(cpu):
    topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
    return {
        name: (topology / name).read_text().strip()
        for name in ("core_id", "physical_package_id", "thread_siblings_list")
    }


def free_ports(count):
    with_sockets = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            with_sockets.append(sock)
        return [s.getsockname()[1] for s in with_sockets]
    finally:
        for sock in with_sockets:
            sock.close()


def process_cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return tuple(int(fields[i]) / os.sysconf("SC_CLK_TCK") for i in (11, 12))


def process_memory(pid):
    fields = {}
    for filename, keep in (
        ("status", {"VmHWM", "VmRSS", "RssAnon", "VmSwap"}),
        ("smaps_rollup", {"Rss", "Pss", "Private_Dirty"}),
    ):
        for line in Path(f"/proc/{pid}/{filename}").read_text().splitlines():
            key, _, rest = line.partition(":")
            if key in keep:
                count, unit = rest.split()
                if unit != "kB":
                    raise ValueError(f"Unexpected Linux memory unit {unit}")
                fields[key] = int(count) * 1024
    return fields


def capture_affinity(pid):
    result = set()
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            result.add(tuple(sorted(os.sched_getaffinity(int(task.name)))))
        except ProcessLookupError:
            continue
    return sorted(result)


def network_fds(pid):
    counts = {"io_uring": 0, "eventpoll": 0}
    for descriptor in Path(f"/proc/{pid}/fd").iterdir():
        try:
            target = os.readlink(descriptor)
        except FileNotFoundError:
            continue
        for kind in counts:
            if target == f"anon_inode:[{kind}]":
                counts[kind] += 1
    return counts


def active_network_fds(pid, port, connections):
    with ExitStack() as sockets:
        client_ports = set()
        for _ in range(connections):
            sock = sockets.enter_context(
                socket.create_connection(("127.0.0.1", port), timeout=3)
            )
            stream = sockets.enter_context(sock.makefile("rb"))
            sock.sendall(b"*1\r\n$4\r\nPING\r\n")
            if stream.readline() != b"+PONG\r\n":
                raise RuntimeError("audit connection did not answer PING")
            client_ports.add(sock.getsockname()[1])
        sockets_seen = set()
        for line in Path("/proc/net/tcp").read_text().splitlines()[1:]:
            fields = line.split()
            if (
                fields[3] == "01"
                and int(fields[1].split(":")[1], 16) == port
                and int(fields[2].split(":")[1], 16) in client_ports
            ):
                sockets_seen.add(f"socket:[{fields[9]}]")
        if len(sockets_seen) != connections:
            raise RuntimeError("audit connections missing from TCP table")
        base = Path(f"/proc/{pid}")
        targets = {}
        for fd in (base / "fd").iterdir():
            try:
                targets[fd.name] = os.readlink(fd)
            except FileNotFoundError:
                continue
        watched = []
        nested = 0
        for fd, kind in targets.items():
            if kind != "anon_inode:[eventpoll]":
                continue
            entries = (base / "fdinfo" / fd).read_text().splitlines()
            registrations = [
                targets.get(row.split()[1]) for row in entries if row.startswith("tfd:")
            ]
            watched.append(sum(target in sockets_seen for target in registrations))
            nested += registrations.count("anon_inode:[eventpoll]")
        return {
            "connections": connections,
            "sockets_per_eventpoll": sorted(watched),
            "nested_eventpoll_registrations": nested,
        }


def commands(bin_root, package, name):
    folder = bin_root / package
    binary = folder / "bin" / name
    loader = folder / "lib" / "ld-linux-x86-64.so.2"
    if loader.is_file():
        return [str(loader), "--library-path", str(folder / "lib"), str(binary)]
    return [str(binary)]


def cpu_worker(allowed, address_space=None):
    def prepare():
        os.sched_setaffinity(0, allowed)
        if address_space:
            resource.setrlimit(resource.RLIMIT_AS, (address_space, address_space))

    return prepare


def own_listener(proc, port):
    rows = Path("/proc/net/tcp").read_text().splitlines()[1:]
    owned = set()
    for f in Path(f"/proc/{proc.pid}/fd").iterdir():
        try:
            owned.add(os.readlink(f))
        except FileNotFoundError:
            continue
    return any(
        row[1] == f"0100007F:{port:04X}"
        and row[3] == "0A"
        and f"socket:[{row[9]}]" in owned
        for row in (line.split() for line in rows)
    )


def probe(port, command):
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        sock.sendall(command.encode() + b"\r\n")
        with sock.makefile("rb") as stream:
            return stream.readline().strip()


def verify_values(port, size, keys=None, changing=False):
    def bulk(stream):
        header = stream.readline()
        if not header.startswith(b"$"):
            raise ValueError(f"expected a bulk string, got {header!r}")
        length = int(header[1:])
        if length < 0:
            raise ValueError("unexpected null value in the seeded database")
        value = stream.read(length)
        if len(value) != length or stream.read(2) != b"\r\n":
            raise ValueError("incomplete bulk string")
        return value

    values = {}
    samples = (None,) * 8 if keys is None else keys
    with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
        with sock.makefile("rb") as stream:
            for key in samples:
                if key is None:
                    sock.sendall(b"*1\r\n$9\r\nRANDOMKEY\r\n")
                    key = bulk(stream)
                sock.sendall(
                    b"*2\r\n$3\r\nGET\r\n$"
                    + str(len(key)).encode()
                    + b"\r\n"
                    + key
                    + b"\r\n"
                )
                value = bulk(stream)
                if len(value) != size:
                    raise ValueError("GET returned the wrong benchmark value size")
                if changing and (
                    value[:-12] != b"x" * (size - 12) or not value[-12:].isdigit()
                ):
                    raise ValueError("GET returned a malformed randomized value")
                values[key] = value
    return values


def current_host_cpu(cpus):
    result = {}
    with open("/proc/stat") as file:
        for line in file:
            fields = line.split()
            if fields[0] in {f"cpu{n}" for n in cpus}:
                ticks = list(map(int, fields[1:9]))
                result[fields[0]] = (sum(ticks), ticks[3] + ticks[4], ticks[7])
    return result


def idle_probe(pid, port, client_cpus):
    previous = os.sched_getaffinity(0)
    os.sched_setaffinity(0, client_cpus)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with sock.makefile("rb") as stream:
                key = b"latency-sample"
                write = b"*3\r\n$3\r\nSET\r\n$14\r\n" + key + b"\r\n$4\r\nidle\r\n"
                read = b"*2\r\n$3\r\nGET\r\n$14\r\n" + key + b"\r\n"
                expected = b"$4\r\nidle\r\n"
                sock.sendall(write)
                if stream.readline() != b"+OK\r\n":
                    raise ValueError("could not seed idle latency probe")
                time.sleep(0.2)
                before = process_cpu(pid)
                start = time.monotonic()
                time.sleep(3)
                wall = time.monotonic() - start
                after = process_cpu(pid)
                result = {
                    "quiet_s": wall,
                    "server_user_s": after[0] - before[0],
                    "server_system_s": after[1] - before[1],
                    "probes": [],
                }
                for delay_us in (250, 600, 2000, 10000):
                    times = []
                    for _ in range(128):
                        gap_start = time.monotonic_ns()
                        time.sleep(delay_us / 1e6)
                        sent = time.monotonic_ns()
                        sock.sendall(read)
                        if stream.read(len(expected)) != expected:
                            raise ValueError("invalid sparse GET response")
                        done = time.monotonic_ns()
                        times.append([(sent - gap_start) / 1000, (done - sent) / 1000])
                    result["probes"].append(
                        {"requested_gap_us": delay_us, "gap_rtt_us": times}
                    )
                return result
    finally:
        os.sched_setaffinity(0, previous)


def measure_one(args, label, base, command, reports):
    port, native = free_ports(2)
    env = {
        k: v for k, v in os.environ.items()
        if not k.startswith("RIVET_") and k != "TOKIO_WORKER_THREADS"
    }
    env.update(
        RIVET_REDIS_BIND=f"127.0.0.1:{port}",
        RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
        LC_ALL="C",
    )
    server_env = env | reports[label].get("environment", {})
    engine = reports[label].get("engine", label)
    if engine in ("Redis", "Valkey"):
        command += [
            "--bind",
            "127.0.0.1",
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
        ]
        command += reports[label].get("network_options", [])
    elif engine == "Dragonfly":
        command += [
            "--proactor_threads=1",
            "--maxmemory=256mb",
            "--bind=127.0.0.1",
            f"--port={port}",
        ]
        command += reports[label].get("network_options", ["--force_epoll"])
    bench = commands(base, "redis", "redis-benchmark") + [
        "--csv",
        "-h",
        "127.0.0.1",
        "-p",
        str(port),
        "-c",
        str(args.connections),
        "-d",
        str(args.value_bytes),
        "-r",
        str(args.keys),
    ]
    if args.threads > 1:
        bench += ["--threads", str(args.threads)]
    client_cpus = cpu_list(args.client_cpus)
    server_cpus = cpu_list(args.server_cpus)
    with (
        tempfile.TemporaryDirectory(dir=base, prefix="server-") as wd,
        tempfile.TemporaryFile() as log,
    ):
        proc = subprocess.Popen(
            command,
            env=server_env,
            cwd=wd,
            stdout=log,
            stderr=subprocess.STDOUT,
            preexec_fn=cpu_worker(server_cpus, args.memory_gib * 1024**3),
        )
        try:
            for _ in range(120):
                if proc.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(f"{label} stopped: {log.read()[-3000:]!r}")
                if own_listener(proc, port) and probe(port, "PING") == b"+PONG":
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError(f"{label} did not bind its own loopback listener")

            def bench_run(ops, count, depth):
                operation = ["-t", ops]
                if args.changing_values:
                    operation = [ops.upper(), "key:__rand_int__"]
                    if ops == "set":
                        operation.append("x" * (args.value_bytes - 12) + "__rand_int__")
                return subprocess.run(
                    [*bench, "-P", str(depth), "-n", str(count), *operation],
                    cwd=wd,
                    env=env,
                    capture_output=True,
                    text=True,
                    check=True,
                    timeout=360,
                    preexec_fn=cpu_worker(client_cpus),
                )

            warmup_depth = args.warmup_pipeline or args.pipeline
            bench_run("set", args.warmup, warmup_depth)
            keys = int(probe(port, "DBSIZE").removeprefix(b":"))
            additional_warmups = 0
            if args.full_warmup:
                for _ in range(8):
                    if keys == args.keys:
                        break
                    bench_run("set", args.keys * 4, warmup_depth)
                    additional_warmups += args.keys * 4
                    keys = int(probe(port, "DBSIZE").removeprefix(b":"))
                if keys != args.keys:
                    raise RuntimeError(f"{label} did not populate the full keyspace")
            if keys < 0.99 * args.keys:
                raise RuntimeError(f"{label} warmed only {keys} keys")
            sample = {
                "seeded_keys": keys,
                "additional_warmup_requests": additional_warmups,
                "started_at": datetime.now(timezone.utc).isoformat(),
            }
            if args.memory_samples:
                sample["warm_process_memory_bytes"] = process_memory(proc.pid)
            warm_values = None
            if args.changing_values:
                warm_values = verify_values(port, args.value_bytes, changing=True)
            for op in ("SET", "GET"):
                before = resource.getrusage(resource.RUSAGE_CHILDREN)
                prev = process_cpu(proc.pid)
                cpus_prev = current_host_cpu(client_cpus | server_cpus)
                load = os.getloadavg()[0]
                start = time.monotonic()
                started_utc = datetime.now(timezone.utc).isoformat()
                if args.perf_events or args.cache_events:
                    from linux_process_counters import ProcessCounters

                    counter = ProcessCounters(proc.pid, args.cache_events)
                else:
                    counter = None
                with counter or nullcontext():
                    run = bench_run(op.lower(), args.requests, args.pipeline)
                wall = time.monotonic() - start
                after = resource.getrusage(resource.RUSAGE_CHILDREN)
                now = process_cpu(proc.pid)
                cpus_now = current_host_cpu(client_cpus | server_cpus)
                rows = list(csv.DictReader(io.StringIO(run.stdout)))
                if len(rows) != 1 or rows[0].pop("test").split()[0].upper() != op:
                    raise RuntimeError(f"{label} unexpected CSV: {run.stdout}")
                record = {key: float(value) for key, value in rows[0].items()}
                if counter:
                    record["server_counters"] = counter.result
                    record["client_context_switches"] = {
                        "voluntary": after.ru_nvcsw - before.ru_nvcsw,
                        "involuntary": after.ru_nivcsw - before.ru_nivcsw,
                    }
                record.update(
                    started_utc=started_utc,
                    finished_utc=datetime.now(timezone.utc).isoformat(),
                    wall_s=wall,
                    server_user_s=now[0] - prev[0],
                    server_system_s=now[1] - prev[1],
                    client_user_s=after.ru_utime - before.ru_utime,
                    client_system_s=after.ru_stime - before.ru_stime,
                    host_load1=[load, os.getloadavg()[0]],
                    host_cpu_busy_pct={
                        cpu: round(
                            100
                            * (
                                1
                                - (idle - cpus_prev[cpu][1])
                                / (total - cpus_prev[cpu][0])
                            ),
                            2,
                        )
                        for cpu, (total, idle, _) in cpus_now.items()
                        if total > cpus_prev[cpu][0]
                    },
                    host_cpu_steal_ticks={
                        cpu: snapshot[2] - cpus_prev[cpu][2]
                        for cpu, snapshot in cpus_now.items()
                    },
                )
                sample[op] = record
                if args.memory_samples:
                    record["process_memory_bytes"] = process_memory(proc.pid)
            sample["server_affinity"] = capture_affinity(proc.pid)
            sample["network_fds"] = network_fds(proc.pid)
            if (
                server_env.get("RIVET_NETWORK_BACKEND") == "io_uring"
                and not sample["network_fds"]["io_uring"]
            ):
                raise RuntimeError(f"{label} has no active io_uring descriptor")
            if args.verify_values:
                checked = verify_values(
                    port, args.value_bytes, warm_values, args.changing_values
                )
                sample["verified_value_reads"] = 8
                if warm_values is not None:
                    sample["verified_value_reads"] = len(checked)
                    changed = sum(
                        value != warm_values[key] for key, value in checked.items()
                    )
                    sample["changed_sampled_values"] = changed
                    if not changed:
                        raise RuntimeError("no sampled key changed value during SET")
            if args.idle_probe:
                sample["idle_probe"] = idle_probe(proc.pid, port, client_cpus)
            if args.audit_network:
                sample["active_network_fds"] = active_network_fds(
                    proc.pid, port, args.connections
                )
            if any(not set(mask) <= server_cpus for mask in sample["server_affinity"]):
                raise RuntimeError(f"{label} escaped requested affinity")
            reports[label]["runs"].append(sample)
            print(
                f"{label}: SET {sample['SET']['rps']:.0f}/s GET {sample['GET']['rps']:.0f}/s",
                flush=True,
            )
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    proc.kill()
            proc.wait()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runtime", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rivet", action="append", default=[], metavar="LABEL=FILE")
    ap.add_argument("--peers", default="Redis,Valkey,Dragonfly")
    ap.add_argument("--valkey-package", default="valkey")
    ap.add_argument("--pipeline", type=int, required=True)
    ap.add_argument("--requests", type=int, required=True)
    ap.add_argument("--rounds", type=int, required=True)
    ap.add_argument("--reverse-pairs", action="store_true")
    ap.add_argument("--balanced-order", action="store_true")
    ap.add_argument("--keys", type=int, default=1024)
    ap.add_argument("--value-bytes", type=int, default=64)
    ap.add_argument("--connections", type=int, default=8)
    ap.add_argument("--threads", type=int, default=1)
    ap.add_argument("--warmup", type=int, default=100000)
    ap.add_argument("--server-cpus", default="4")
    ap.add_argument("--client-cpus", default="6")
    ap.add_argument("--memory-gib", default=8, type=int)
    ap.add_argument("--perf-events", action="store_true")
    ap.add_argument("--cache-events", action="store_true")
    ap.add_argument("--memory-samples", action="store_true")
    ap.add_argument("--verify-values", action="store_true")
    ap.add_argument("--idle-probe", action="store_true")
    ap.add_argument("--warmup-pipeline", type=int)
    ap.add_argument("--full-warmup", action="store_true")
    ap.add_argument("--changing-values", action="store_true")
    ap.add_argument("--audit-network", action="store_true")
    ap.add_argument("--rivet-poll-us", action="append", default=[], metavar="LABEL=US")
    ap.add_argument("--rivet-network", action="append", default=[], metavar="LABEL=BACKEND")
    ap.add_argument(
        "--rivet-setting", action="append", default=[], metavar="LABEL=NAME=VALUE"
    )
    ap.add_argument(
        "--dragonfly-network",
        action="append",
        default=[],
        metavar="LABEL=BACKEND,POLL_US",
    )
    ap.add_argument("--peer-hz", action="append", default=[], metavar="LABEL=ENGINE,HZ")
    ap.add_argument(
        "--peer-io-threads", action="append", default=[], metavar="LABEL=ENGINE,COUNT"
    )
    args = ap.parse_args()
    if (
        min(
            args.keys,
            args.value_bytes,
            args.threads,
            args.connections,
            args.requests,
            args.rounds,
            args.pipeline,
            args.warmup,
            args.memory_gib,
        )
        < 1
    ):
        ap.error("workload parameters must be positive")
    if args.threads > len(cpu_list(args.client_cpus)):
        ap.error("every client thread needs a designated CPU")
    cpus = cpu_list(args.server_cpus) | cpu_list(args.client_cpus)
    topology = {cpu: cpu_topology(cpu) for cpu in sorted(cpus)}
    if (
        len({(v["physical_package_id"], v["core_id"]) for v in topology.values()})
        != len(cpus)
        or cpu_list(args.server_cpus) & cpu_list(args.client_cpus)
        or not cpus <= os.sched_getaffinity(0)
    ):
        ap.error("choose distinct available physical cores")
    base = args.runtime.resolve()
    config = {}
    for spec in args.rivet:
        label, filename = spec.split("=", 1)
        config[label] = [str((base / filename).resolve())]
    server_env = {}
    for spec in args.rivet_poll_us:
        label, value = spec.split("=", 1)
        if label not in config or int(value) < 0:
            ap.error(
                "poll settings require a configured RIVET label and nonnegative microseconds"
            )
        server_env[label] = {"RIVET_NETWORK_POLL_US": str(int(value))}
    for spec in args.rivet_network:
        label, backend = spec.split("=", 1)
        if label not in config or backend not in ("tokio", "io_uring"):
            ap.error("RIVET network settings require a configured label and backend")
        server_env.setdefault(label, {})["RIVET_NETWORK_BACKEND"] = backend
    bounds = {
        "TOKIO_WORKER_THREADS": (1, 256),
        "RIVET_GROUP_WRITES": (0, 1),
        "RIVET_SOCKET_GROUP": (0, 1),
        "RIVET_EXPERIMENTAL_EPOLL": (0, 1),
        "RIVET_POLL_GAP_NS": (0, 4000),
        "RIVET_POLL_PAUSE": (0, 255),
        "RIVET_REACTOR_INTERVAL": (1, 256),
    }
    for spec in args.rivet_setting:
        label, name, value = spec.split("=", 2)
        if (
            label not in config
            or name not in bounds
            or not bounds[name][0] <= int(value) <= bounds[name][1]
        ):
            ap.error("invalid RIVET server networking setting")
        server_env.setdefault(label, {})[name] = str(int(value))
    peers = {
        "Redis": ("redis", "redis-server"),
        "Valkey": (args.valkey_package, "valkey-server"),
        "Dragonfly": ("dragonfly", "dragonfly"),
    }
    for label in filter(None, args.peers.split(",")):
        config[label] = commands(base, *peers[label])
    dragonfly_options = {}
    for spec in args.dragonfly_network:
        label, value = spec.split("=", 1)
        backend, delay = value.split(",", 1)
        if label in config or backend not in ("epoll", "uring") or int(delay) < 0:
            ap.error(
                "Dragonfly profiles need a distinct label, epoll or uring, and nonnegative microseconds"
            )
        config[label] = commands(base, *peers["Dragonfly"])
        opts = [f"--shard_thread_busy_polling_usec={int(delay)}"]
        if backend == "epoll":
            opts.append("--force_epoll")
        dragonfly_options[label] = opts
    peer_options = {}
    for option, specs, maximum in (
        ("--hz", args.peer_hz, 500),
        ("--io-threads", args.peer_io_threads, 128),
    ):
        for spec in specs:
            label, value = spec.split("=", 1)
            engine, count = value.split(",", 1)
            if (
                label in config
                or engine not in ("Redis", "Valkey")
                or not 1 <= int(count) <= maximum
            ):
                ap.error(
                    f"{option} requires a distinct label, Redis or Valkey, and a value from 1 to {maximum}"
                )
            config[label] = commands(base, *peers[engine])
            peer_options[label] = (engine, [option, str(int(count))])
    if not config:
        ap.error("at least one server is required")
    if args.changing_values and (
        args.value_bytes < 12 or args.keys < 2 or not args.verify_values
    ):
        ap.error("changing values require at least 12 bytes, two keys and value verification")
    args.warmup = max(args.warmup, args.keys * 12)
    field_names = (
        "pipeline",
        "requests",
        "rounds",
        "keys",
        "value_bytes",
        "connections",
        "threads",
        "warmup",
        "server_cpus",
        "client_cpus",
        "memory_gib",
        "warmup_pipeline",
        "full_warmup",
        "changing_values",
    )
    data = {
        "parameters": {name: getattr(args, name) for name in field_names},
        "kernel": platform.release(),
        "arch": platform.machine(),
        "cpu_topology": topology,
        "cpu_model": next(
            l.split(":", 1)[1].strip()
            for l in Path("/proc/cpuinfo").read_text().splitlines()
            if l.startswith("model name")
        ),
        "client_sha256": digest(base / "redis" / "bin" / "redis-benchmark"),
        "client_version": subprocess.check_output(
            commands(base, "redis", "redis-benchmark") + ["--version"], text=True
        ).strip(),
        "servers": {},
        "round_order": [],
        "completed_rounds": 0,
    }
    for label, cmd in config.items():
        data["servers"][label] = {
            "sha256": digest(Path(cmd[-1])),
            "environment": server_env.get(label, {}),
            "version": subprocess.run(
                cmd + ["--version"], capture_output=True, text=True, check=True
            ).stdout.strip(),
            "runs": [],
        }
        if label in dragonfly_options:
            data["servers"][label].update(
                engine="Dragonfly", network_options=dragonfly_options[label]
            )
        if label in peer_options:
            engine, options = peer_options[label]
            data["servers"][label].update(engine=engine, network_options=options)
    labels = list(config)
    if args.balanced_order and (args.reverse_pairs or len(labels) % 2):
        ap.error(
            "balanced order requires an even number of servers and cannot combine with reverse pairs"
        )

    def write():
        tmp = args.out.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        tmp.replace(args.out)

    for n in range(args.rounds):
        if args.balanced_order:
            offsets = [
                k // 2 if k % 2 == 0 else -(k // 2 + 1) for k in range(len(labels))
            ]
            order = [labels[(n + offset) % len(labels)] for offset in offsets]
        else:
            idx = (n // 2 if args.reverse_pairs else n) % len(labels)
            order = labels[idx:] + labels[:idx]
            reverse = n % 2 if args.reverse_pairs else n // len(labels) % 2
            if reverse:
                order.reverse()
        data["round_order"].append(order)
        for label in order:
            measure_one(args, label, base, config[label].copy(), data["servers"])
        data["completed_rounds"] = n + 1
        write()
    for item in data["servers"].values():
        item["summary"] = {}
        for op in ("SET", "GET"):
            item["summary"][op] = {}
            for metric in ("rps", "p99_latency_ms"):
                values = [sample[op][metric] for sample in item["runs"]]
                item["summary"][op][metric] = {
                    "min": min(values),
                    "median": statistics.median(values),
                    "max": max(values),
                }
    write()


if __name__ == "__main__":
    main()
