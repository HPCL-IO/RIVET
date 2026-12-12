"""Compare one outstanding RESP request with blocking or bounded client reads on Linux."""
import argparse
from contextlib import contextmanager
import datetime
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import sys
import time


def free_ports():
    with socket.socket() as redis, socket.socket() as native:
        redis.bind(("127.0.0.1", 0))
        native.bind(("127.0.0.1", 0))
        return redis.getsockname()[1], native.getsockname()[1]


def binary(path):
    resolved = shutil.which(path)
    if resolved is None:
        raise ValueError(f"Missing executable {path}")
    return str(Path(resolved).resolve())


def sha256(path):
    with open(path, "rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def launch(label, paths, port, native, poll_us):
    env = {name: value for name, value in os.environ.items() if not name.startswith("RIVET_")}
    base = label.split("/")[0]
    executable = paths[base]
    if base == "RIVET":
        env.update(TOKIO_WORKER_THREADS="1", RIVET_REDIS_BIND=f"127.0.0.1:{port}",
                   RIVET_NATIVE_BIND=f"127.0.0.1:{native}", RIVET_NETWORK_POLL_US=str(poll_us))
        return [executable], env
    if base in {"Redis", "Valkey"}:
        command = [executable, "--bind", "127.0.0.1", "--port", str(port),
                   "--save", "", "--appendonly", "no"]
        if label == "Redis/100":
            command += ["--hz", "100"]
        return command, env
    command = [executable, "--bind=127.0.0.1", f"--port={port}",
               "--proactor_threads=1", "--maxmemory=256mb"]
    if "/uring" not in label:
        command.append("--force_epoll")
    if poll_us:
        command.append(f"--shard_thread_busy_polling_usec={poll_us}")
    return command, env


@contextmanager
def server(label, paths, cpu, poll_us):
    port, native = free_ports()
    command, env = launch(label, paths, port, native, poll_us)
    with tempfile.TemporaryDirectory(prefix="p1-server-") as directory:
        log = Path(directory) / "server.log"
        with log.open("wb") as stream:
            p = subprocess.Popen(["taskset", "-c", str(cpu), *command],
                                 cwd=directory, env=env, stdout=stream, stderr=subprocess.STDOUT)
            try:
                for _ in range(500):
                    if p.poll() is not None:
                        raise RuntimeError(f"{label} exited: {log.read_text(errors='replace')[-2000:]}")
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.1) as s:
                            s.sendall(b"*1\r\n$4\r\nPING\r\n")
                            with s.makefile("rb") as f:
                                if f.readline() == b"+PONG\r\n":
                                    break
                    except OSError:
                        pass
                    time.sleep(0.02)
                else:
                    raise RuntimeError(f"{label} did not become ready")
                yield p, port
            finally:
                p.send_signal(signal.SIGTERM)
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()


def drivers(pid):
    result = set()
    for path in Path(f"/proc/{pid}/fd").iterdir():
        try:
            target = os.readlink(path)
        except FileNotFoundError:
            continue
        if target in {"anon_inode:[eventpoll]", "anon_inode:[io_uring]"}:
            result.add(target)
    return sorted(result)


def canary(cpus):
    code = ("import time; start=time.monotonic(); cpu=time.process_time(); "
            "exec('while time.process_time()-cpu < .04: pass'); "
            "print((time.process_time()-cpu)/(time.monotonic()-start))")
    children = [subprocess.Popen(["taskset", "-c", str(cpu), sys.executable, "-c", code],
                                 text=True, stdout=subprocess.PIPE) for cpu in cpus]
    shares = []
    for child in children:
        output, _ = child.communicate(timeout=10)
        if child.returncode:
            raise RuntimeError("CPU canary failed")
        shares.append(round(float(output), 4))
    return shares


def pressure():
    return Path("/proc/pressure/cpu").read_text().splitlines()[0]


def save(path, data):
    staged = path.with_suffix(".tmp")
    staged.write_text(json.dumps(data, indent=2) + "\n")
    staged.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name, default in [("rivet", "rivet-server"), ("redis", "redis-server"),
                          ("valkey", "valkey-server"), ("dragonfly", "dragonfly"),
                          ("client", "./p1_client")]:
        parser.add_argument("--" + name, default=default)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--matrix", choices=["standard", "dedicated"], default="standard")
    parser.add_argument("--paired-polling", action="store_true",
                        help="Interleave each command across servers, poll the client and measure CPU availability")
    parser.add_argument("--rivet-revision", required=True)
    parser.add_argument("--server-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--requests", type=int, default=40000)
    parser.add_argument("--warmup", type=int, default=3000)
    parser.add_argument("--keys", type=int, default=1024)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--client-spin-us", type=int, default=75)
    parser.add_argument("--rivet-poll-us", type=int, default=300)
    args = parser.parse_args()
    if args.server_cpu == args.client_cpu or args.rounds < 1:
        parser.error("Select two distinct logical CPUs and at least one round")
    paths = {name: binary(getattr(args, name.lower()))
             for name in ["RIVET", "Redis", "Valkey", "Dragonfly", "Client"]}
    sibling_path = "/sys/devices/system/cpu/cpu{}/topology/thread_siblings_list"
    configs = [("RIVET", 0), ("Redis", 0), ("Valkey", 0), ("Dragonfly", 0)]
    if args.rivet_poll_us:
        configs.append(("RIVET/poll", args.rivet_poll_us))
    if args.matrix == "dedicated":
        if args.rivet_poll_us <= 0:
            parser.error("The dedicated matrix requires a positive server polling window")
        configs = [("RIVET/poll", args.rivet_poll_us), ("Dragonfly/epoll", 0),
                   ("Dragonfly/epoll/poll", args.rivet_poll_us), ("Dragonfly/uring", 0),
                   ("Dragonfly/uring/poll", args.rivet_poll_us)]
    result = {
        "matrix": args.matrix, "paired_polling": args.paired_polling,
        "created": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "kernel": platform.release(), "machine": platform.machine(),
        "rivet_revision": args.rivet_revision, "binary_sha256": {key: sha256(value) for key, value in paths.items()},
        "server_cpu": args.server_cpu, "client_cpu": args.client_cpu,
        "siblings": {str(cpu): Path(sibling_path.format(cpu)).read_text().strip()
                     for cpu in [args.server_cpu, args.client_cpu]},
        "versions": {key: re.sub(r"\x1b\[[0-9;]*m", "", subprocess.check_output(
                         [paths[key], "--version"], text=True, stderr=subprocess.STDOUT)).strip()
                     for key in ["Redis", "Valkey", "Dragonfly"]},
        "workload": {"requests": args.requests, "warmup": args.warmup, "keys": args.keys,
                     "connections": 1, "pipeline": 1, "value_bytes": 64, "rounds": args.rounds},
        "drivers": {}, "unavailable": {}, "samples": [],
    }
    if args.output.exists():
        parser.error(f"Output exists: {args.output}")
    for round_no in range(args.rounds):
        rotate = round_no % len(configs)
        order = configs[rotate:] + configs[:rotate]
        cases = list(itertools.product(["set", "get"], [0, args.client_spin_us]))
        if round_no % 2:
            cases.reverse()
        groups = [[case] for case in cases if case[1] != 0] if args.paired_polling else [cases]
        for group in groups:
            for label, poll_us in order:
                if label in result["unavailable"]:
                    continue
                if "/uring" in label and label not in result["drivers"]:
                    try:
                        with server(label, paths, args.server_cpu, poll_us) as (probe, _):
                            observed = drivers(probe.pid)
                            if "anon_inode:[io_uring]" not in observed:
                                result["unavailable"][label] = f"No io_uring descriptor; observed {observed}"
                    except RuntimeError as error:
                        result["unavailable"][label] = str(error)
                    if label in result["unavailable"]:
                        save(args.output, result)
                        continue
                with server(label, paths, args.server_cpu, poll_us) as (p, port):
                    result["drivers"][label] = drivers(p.pid)
                    for op, spin_us in group:
                        cmd = ["taskset", "-c", str(args.client_cpu), paths["Client"], "127.0.0.1",
                               str(port), op, str(args.requests), str(args.warmup), str(args.keys),
                               str(spin_us), str(p.pid)]
                        if args.paired_polling:
                            before = canary([args.server_cpu, args.client_cpu])
                            pressure_before = pressure()
                        sample = json.loads(subprocess.check_output(cmd, text=True, timeout=180))
                        if args.paired_polling:
                            after = canary([args.server_cpu, args.client_cpu])
                            sample.update(canary_before=before, canary_after=after,
                                          canary_min_share=min(before + after),
                                          cpu_pressure_before=pressure_before, cpu_pressure_after=pressure())
                        sample.update(server=label, round=round_no + 1, server_poll_us=poll_us)
                        result["samples"].append(sample)
                        save(args.output, result)
                print(f"round {round_no+1}, {label}", flush=True)


if __name__ == "__main__":
    main()
