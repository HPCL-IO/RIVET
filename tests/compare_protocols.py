"""Measure checked loopback GET and SET with each RIVET protocol and server configuration."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
ARMS = {
    "full-resp": ("full", "resp", True),
    "full-rvt1": ("full", "rvt1", True),
    "full-rvt2": ("full", "rvt2", True),
    "full-rvt2-resp-off": ("full", "rvt2", False),
    "native-rvt2": ("native", "rvt2", False),
}
PAIRS = {
    "full_rvt1_vs_resp": ("full-rvt1", "full-resp"),
    "full_rvt2_vs_resp": ("full-rvt2", "full-resp"),
    "full_rvt2_vs_rvt1": ("full-rvt2", "full-rvt1"),
    "full_resp_listener_off_vs_on": ("full-rvt2-resp-off", "full-rvt2"),
    "native_vs_full_resp_off": ("native-rvt2", "full-rvt2-resp-off"),
}


def sha256(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def design(round_index, scenario, variants=ARMS):
    arms = list(variants)
    period, offset = divmod(round_index, len(arms))
    steps = [0]
    while len(steps) < len(arms):
        steps.extend((len(steps) // 2 + 1, -(len(steps) // 2 + 1)))
    order = [arms[(offset + scenario + i) % len(arms)] for i in steps[:len(arms)]]
    return order[::-1] if period % 2 else order


def receive(stream, length):
    buf = bytearray()
    while len(buf) < length:
        piece = stream.recv(length - len(buf))
        if not piece:
            raise EOFError("incomplete readiness reply")
        buf.extend(piece)
    return buf


def probe_native(ports):
    with socket.create_connection(("127.0.0.1", ports[1]), timeout=1) as sock:
        request_id = 37
        sock.sendall(b"RVT\x02" + struct.pack(">IQHBBHH", 20, request_id, 0, 2, 0, 0, 0))
        total, ident, kind, flags, epoch_len = struct.unpack(">IQBBH", receive(sock, 16))
        if (ident, kind, flags) != (request_id, 0, 0) or not 0 < epoch_len <= 128 or total != 18 + epoch_len:
            raise ValueError("unexpected RVT/2 readiness header")
        if receive(sock, epoch_len + 2)[-2:] != b"\0\0":
            raise ValueError("RVT/2 readiness batch returned items")


def probe(ports, resp, native=True):
    if native:
        probe_native(ports)
    if resp:
        with socket.create_connection(("127.0.0.1", ports[0]), timeout=1) as sock:
            sock.sendall(b"*1\r\n$4\r\nPING\r\n")
            if receive(sock, 7) != b"+PONG\r\n":
                raise ValueError("unexpected RESP readiness response")
    else:
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", ports[0])) == 0:
                raise ValueError("the disabled RESP address is accepting connections")


def arm_env(ports, variant, resp):
    env = {
        "RIVET_NATIVE_BIND": f"127.0.0.1:{ports[1]}",
        "RIVET_REDIS_BIND": f"127.0.0.1:{ports[0]}",
    }
    if variant in ("full", "previous"):
        env.update(TOKIO_WORKER_THREADS="1", RIVET_NETWORK_POLL_US="0", RIVET_NETWORK_BACKEND="tokio")
        if not resp:
            env["RIVET_RESP"] = "off"
    else:
        env.update(RIVET_NATIVE_WORKERS="1", RIVET_NATIVE_NUMA="auto")
    return env


@contextmanager
def server(args, arm):
    variant, protocol, resp = args.arms[arm]
    ports = free_ports(2)
    options = []
    if variant == "redis":
        options = ["--bind", "127.0.0.1", "--port", str(ports[0]), "--save", "", "--appendonly", "no"]
        binding = {}
    else:
        binding = arm_env(ports, variant, resp)
        if arm == "profile-resp":
            binding["RIVET_REDIS_COMPAT"] = "8.0"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "TOKIO_", "OTEL_"))}
    with tempfile.TemporaryDirectory(prefix="rivet-wire-") as tmp, tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(
            ["taskset", "-c", str(args.server_cpu), str(getattr(args, variant)), *options],
            cwd=tmp, stdout=log, stderr=subprocess.STDOUT, env={**env, **binding},
        )
        try:
            deadline = time.monotonic() + 15
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    probe(ports, resp, variant != "redis")
                    break
                except (ConnectionRefusedError, TimeoutError):
                    time.sleep(0.01)
            else:
                log.seek(0)
                raise RuntimeError(f"{arm} failed to start: {log.read(16384).decode(errors='replace')}")
            port = ports[0 if protocol == "resp" else 1]
            yield proc, protocol, f"127.0.0.1:{port}", binding
            if proc.poll() is not None:
                raise RuntimeError(f"{arm} exited unexpectedly with {proc.returncode}")
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise


def run_sample(args, arm, work, depth):
    operations = args.single_ops if depth == 1 else args.batch_ops
    with server(args, arm) as (proc, protocol, addr, binding):
        start = datetime.now(timezone.utc).isoformat()
        cmd = ["taskset", "-c", str(args.client_cpu), str(args.client), protocol, addr, work,
               str(depth), str(args.keys), str(args.value_bytes), str(args.warmup_ops),
               str(operations), str(proc.pid)]
        measured = subprocess.run(cmd, capture_output=True, timeout=180, text=True)
        if measured.returncode:
            raise RuntimeError(f"{arm} {work} P{depth}: {measured.stderr.strip()}")
        data = json.loads(measured.stdout)
        if (data["verified_ops"], data["verified_final_keys"], data["batches"]) != (
                operations, args.keys, operations // depth):
            raise ValueError(f"incomplete sample: {data}")
        affinity = capture_affinity(proc.pid)
        if affinity != [(args.server_cpu,)]:
            raise ValueError(f"server threads left their assigned CPU: {affinity}")
        return {**data, "arm": arm, "operation": work, "depth": depth, "env": binding,
                "started_utc": start, "server_affinity": affinity}


def summarize(rows, depths, arms=ARMS, pairs=PAIRS):
    summaries = []
    comparisons = []
    for depth in depths:
        for work in ("get", "set"):
            matching = [r for r in rows if r["depth"] == depth and r["operation"] == work]
            groups = {arm: [r for r in matching if r["arm"] == arm] for arm in arms}
            for arm, samples in groups.items():
                rates = [s["throughput_ops_s"] for s in samples]
                tails = [s["p99_batch_ns"] for s in samples]
                summaries.append({"arm": arm, "depth": depth, "operation": work,
                                  "samples": len(samples), "throughput_median_ops_s": statistics.median(rates),
                                  "throughput_range_ops_s": [min(rates), max(rates)],
                                  "p99_batch_median_ns": statistics.median(tails),
                                  "p99_batch_range_ns": [min(tails), max(tails)]})
            for label, (lhs, rhs) in pairs.items():
                paired = []
                for a, b in zip(groups[lhs], groups[rhs], strict=True):
                    if a["round"] != b["round"]:
                        raise ValueError("the paired samples do not belong to the same round")
                    paired.append({"round": a["round"], "rate_ratio": a["throughput_ops_s"] / b["throughput_ops_s"],
                                   "p99_ratio": a["p99_batch_ns"] / b["p99_batch_ns"]})
                comparisons.append({"pair": label, "numerator": lhs, "denominator": rhs, "depth": depth,
                                    "operation": work, "rounds": paired,
                                    "median_rate_ratio": statistics.median(p["rate_ratio"] for p in paired),
                                    "median_p99_ratio": statistics.median(p["p99_ratio"] for p in paired)})
    return summaries, comparisons


def write_report(path, report):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("full", "client"):
        p.add_argument("--" + name, required=True, type=Path)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--native", type=Path, help="compare all Rivet protocols")
    mode.add_argument("--redis", type=Path, help="compare the same RESP workload with a private Redis process")
    p.add_argument("--previous", type=Path, help="previous Rivet release for the RESP comparison")
    p.add_argument("--server-cpu", required=True, type=int)
    p.add_argument("--client-cpu", required=True, type=int)
    p.add_argument("--revision", required=True, help="Git revision used to build the Rivet executables")
    p.add_argument("--rounds", type=int, default=10)
    p.add_argument("--depths", type=int, nargs="+", default=[1, 64])
    p.add_argument("--keys", type=int, default=1024)
    p.add_argument("--value-bytes", type=int, default=64)
    p.add_argument("--warmup-ops", type=int, default=8192)
    p.add_argument("--single-ops", type=int, default=65536)
    p.add_argument("--batch-ops", type=int, default=524288)
    p.add_argument("--output", required=True, type=Path)
    args = p.parse_args()
    if sys.platform != "linux":
        p.error("run inside Linux to verify physical CPU topology and sample process CPU time")
    if (args.rounds < 1 or not 0 < args.keys <= 65536 or not 9 <= args.value_bytes <= 4096
            or len(set(args.depths)) != len(args.depths) or any(
                not 0 < d <= 64 or args.keys % d for d in args.depths)
            or any(n < args.keys or n % args.keys for n in (args.warmup_ops, args.single_ops, args.batch_ops))):
        p.error("use at least one round and complete passes over equal-sized batches and keys")
    cpus = {args.server_cpu, args.client_cpu}
    if len(cpus) != 2 or not cpus <= os.sched_getaffinity(0):
        p.error("choose two different CPUs within the available affinity mask")
    topology = {c: cpu_topology(c) for c in cpus}
    if len({(t["physical_package_id"], t["core_id"]) for t in topology.values()}) != 2:
        p.error("server and client must run on different physical cores")
    if args.output.exists():
        p.error(f"output already exists: {args.output}")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    artifacts = {}
    args.arms, pairs = ARMS, PAIRS
    if args.redis:
        args.arms = {"full-resp": ARMS["full-resp"], "profile-resp": ARMS["full-resp"],
                     "redis": ("redis", "resp", True)}
        pairs = {"profile_vs_default": ("profile-resp", "full-resp"),
                 "profile_vs_redis": ("profile-resp", "redis"),
                 "default_vs_redis": ("full-resp", "redis")}
        if args.previous:
            args.arms["previous"] = ("previous", "resp", True)
            pairs["default_vs_previous"] = ("full-resp", "previous")
            pairs["profile_vs_previous"] = ("profile-resp", "previous")
    elif args.previous:
        p.error("--previous requires --redis")
    for name in sorted({"client", *(arm[0] for arm in args.arms.values())}):
        path = getattr(args, name).resolve(strict=True)
        setattr(args, name, path)
        artifacts[name] = {"file": path.name, "sha256": sha256(path), "size_bytes": path.stat().st_size}
    sources = [Path(__file__), ROOT / "examples/protocol_compare.rs", ROOT / "tools/compare_linux_processes.py"]
    report = {"schema_version": 1, "completed": False, "revision": args.revision, "artifacts": artifacts,
              "scripts_sha256": {str(f.relative_to(ROOT)): sha256(f) for f in sources},
              "environment": {"kernel": platform.release(), "architecture": platform.machine(),
                              "os": platform.platform(), "python": platform.python_version(),
                              "cpu_model": next((l.split(":", 1)[1].strip() for l in
                                                Path("/proc/cpuinfo").read_text().splitlines()
                                                if l.startswith("model name")), None),
                              "affinity_available": sorted(os.sched_getaffinity(0)), "topology": topology,
                              "clock_ticks_per_second": os.sysconf("SC_CLK_TCK")},
              "settings": {k: v for k, v in vars(args).items() if not isinstance(v, Path)},
              "samples": []}
    if args.redis:
        report["redis_version"] = subprocess.check_output([args.redis, "--version"], text=True).strip()
    scenarios = [(w, d) for d in args.depths for w in ("get", "set")]
    write_report(args.output, report)
    for i in range(args.rounds):
        for shift in range(len(scenarios)):
            j = (i + shift) % len(scenarios)
            work, depth = scenarios[j]
            for pos, arm in enumerate(design(i, j, args.arms), 1):
                sample = run_sample(args, arm, work, depth)
                report["samples"].append({**sample, "round": i + 1, "position": pos})
                write_report(args.output, report)
        print(f"Round {i + 1}/{args.rounds} verified", flush=True)
    report["summary"], report["paired_comparisons"] = summarize(report["samples"], args.depths, args.arms, pairs)
    report["completed"] = True
    write_report(args.output, report)


if sys.platform == "linux":
    sys.path.insert(0, str(ROOT / "tools"))
    from compare_linux_processes import capture_affinity, cpu_topology, free_ports

if __name__ == "__main__":
    main()
