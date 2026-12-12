"""Compare standalone RESP servers using identical, interleaved redis-benchmark runs."""
import argparse
import csv
import io
import json
from pathlib import Path
import statistics
import subprocess
import time
import uuid


def cpu_set(spec):
    result = set()
    for group in spec.split(","):
        start, _, end = group.partition("-")
        result.update(range(int(start), int(end or start) + 1))
    return result


def measure(args):
    def run(*argv, timeout=180, check=True):
        result = subprocess.run([args.runtime, *argv], capture_output=True, text=True,
                                check=False, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip())
        return result.stdout.strip()

    def counters(container):
        lines = run("exec", container, "sh", "-c", "cat /proc/1/stat /proc/loadavg /proc/stat").splitlines()
        proc = lines[0].rsplit(")", 1)[1].split()
        cpus = {}
        for line in lines[2:]:
            fields = line.split()
            if not fields[0].startswith("cpu") or not fields[0][3:].isdigit():
                continue
            if int(fields[0][3:]) in measured_cpus:
                ticks = list(map(int, fields[1:9]))
                cpus[fields[0]] = (sum(ticks), ticks[3] + ticks[4])
        return int(proc[11]), int(proc[12]), float(lines[1].split()[0]), cpus

    measured_cpus = cpu_set(args.server_cpus) | cpu_set(args.client_cpus)
    host = json.loads(run("info", "--format", "json"))["host"]
    warmup = max(args.keys * 12, args.warmup)
    data = {"host": {k: host.get(k) for k in ("arch", "cpus", "kernel", "os", "memTotal")},
            "requests": args.requests, "warmup_requests": warmup,
            "connections": args.connections, "pipeline": args.pipeline,
            "keyspace": args.keys, "value_bytes": args.bytes, "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus, "client_image": args.redis_image,
            "workload": ["SET", "GET"], "requested_rounds": args.runs,
            "completed_rounds": 0, "round_order": [], "servers": {}}
    options = ["--pull=never", "--network", "none"]
    data["client_image_id"] = run("image", "inspect", args.redis_image, "--format", "{{.Id}}")
    data["client_version"] = run("run", "--rm", *options, "--entrypoint", "redis-benchmark",
                                 args.redis_image, "--version")
    topology = run("run", "--rm", *options, "--entrypoint", "sh", args.redis_image, "-c",
                   'for f in /sys/devices/system/cpu/cpu[0-9]*/topology/thread_siblings_list; '
                   'do cat "$f"; done')
    data["host"]["smt_siblings"] = sorted(set(topology.splitlines()))
    data["host"]["cpu_model"] = run("run", "--rm", *options, "--entrypoint", "sh", args.redis_image,
                                    "-c", "sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1")
    ticks_per_second = int(run("run", "--rm", *options, "--entrypoint", "getconf", args.redis_image, "CLK_TCK"))
    configs = []
    if args.baseline_rivet_image:
        configs.append(("RIVET baseline", args.baseline_rivet_image, ["rivet-server"]))
    if not args.rivet_only:
        configs.append(("Redis", args.redis_image, ["redis-server", "--save", "", "--appendonly", "no"]))
    configs.append(("RIVET", args.rivet_image, ["rivet-server"]))
    if not args.rivet_only:
        configs.extend([
            ("Valkey", args.valkey_image, ["valkey-server", "--save", "", "--appendonly", "no"]),
            ("Dragonfly", args.dragonfly_image, ["dragonfly", "--force_epoll", "--proactor_threads=1",
                                                "--maxmemory=256mb", "--bind=127.0.0.1", "--port=6379"]),
        ])
    for label, image, argv in configs:
        record = {"image": image, "id": run("image", "inspect", image, "--format", "{{.Id}}"),
                  "args": argv, "runs": [], "warm_key_counts": [], "thread_cpu_masks": [], "cpu_samples": []}
        if argv == ["rivet-server"]:
            result = run("run", "--rm", *options, "--entrypoint", "sh", image, "-c",
                         'sha256sum "$(command -v rivet-server)"')
            record["binary_sha256"] = result.split()[0]
        data["servers"][label] = record

    for round_id in range(args.runs):
        offset = round_id % len(configs)
        order = configs[offset:] + configs[:offset]
        if round_id // len(configs) % 2:
            order.reverse()
        data["round_order"].append([label for label, _, _ in order])
        for label, image, argv in order:
            record = data["servers"][label]
            name = "rivet-benchmark-" + uuid.uuid4().hex
            try:
                run("run", "-d", "--name", name, *options, "--entrypoint", "taskset", "--tmpfs",
                    "/data", image, "-c", args.server_cpus, *argv)
                client = ["run", "--rm", "--pull=never", "--network", "container:" + name,
                          "--entrypoint", "taskset", args.redis_image, "-c", args.client_cpus]
                for _ in range(15):
                    if run(*client, "redis-cli", "ping", check=False) == "PONG":
                        break
                    time.sleep(0.2)
                else:
                    raise RuntimeError(f"{label} startup failed: {run('logs', name, check=False)}")
                bench = [*client, "redis-benchmark", "--csv", "-h", "127.0.0.1", "-p", "6379",
                         "-c", str(args.connections), "-P", str(args.pipeline), "-d", str(args.bytes),
                         "-r", str(args.keys)]
                run(*bench, "-t", "set", "-n", str(warmup))
                seeded = int(run(*client, "redis-cli", "DBSIZE"))
                if seeded < args.keys * .99:
                    raise RuntimeError(f"{label} seeded {seeded} of {args.keys} keys")
                record["warm_key_counts"].append(seeded)
                before = counters(name)
                out = run(*bench, "-t", "set,get", "-n", str(args.requests))
                after = counters(name)
                busy = {}
                for cpu, (total, idle) in after[3].items():
                    ticks, empty = before[3][cpu]
                    if total > ticks:
                        busy[cpu] = round(100 * (1 - (idle - empty) / (total - ticks)), 2)
                record["cpu_samples"].append({"server_user_s": (after[0] - before[0]) / ticks_per_second,
                                              "server_system_s": (after[1] - before[1]) / ticks_per_second,
                                              "host_load1": [before[2], after[2]], "host_cpu_busy_pct": busy})
                rows = list(csv.DictReader(io.StringIO(out)))
                if [row.get("test") for row in rows] != ["SET", "GET"]:
                    raise RuntimeError(f"Unexpected benchmark response for {label}: {out}")
                sample = {row["test"]: {k: float(v) for k, v in row.items() if k != "test"} for row in rows}
                record["runs"].append(sample)
                affinity = run("exec", name, "sh", "-c",
                               "awk '/^Cpus_allowed_list:/ {print $2}' /proc/1/task/*/status | sort -u")
                masks = affinity.splitlines()
                if not masks or any(not cpu_set(mask) <= cpu_set(args.server_cpus) for mask in masks):
                    raise RuntimeError(f"{label} changed its requested CPU affinity: {masks}")
                record["thread_cpu_masks"].append(masks)
                print(f"Round {round_id + 1}: {label}, "
                      f"SET {sample['SET']['rps']:.0f}/s, GET {sample['GET']['rps']:.0f}/s", flush=True)
            finally:
                run("rm", "-f", name, check=False)
        data["completed_rounds"] = round_id + 1
        if args.out:
            args.out.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8", newline="\n")

    for record in data["servers"].values():
        summary = {}
        for op in ("SET", "GET"):
            summary[op] = {}
            for metric in ("rps", "p99_latency_ms"):
                samples = [item[op][metric] for item in record["runs"]]
                summary[op][metric] = {"min": min(samples), "median": statistics.median(samples),
                                       "max": max(samples)}
        record["summary"] = summary
        record["median_rps"] = {op: summary[op]["rps"]["median"] for op in summary}
    return data


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", default="podman")
    p.add_argument("--rivet-image", required=True)
    p.add_argument("--baseline-rivet-image", help="include an earlier RIVET image in the same rounds")
    p.add_argument("--rivet-only", action="store_true", help="run only the supplied RIVET images")
    p.add_argument("--redis-image", default="docker.io/library/redis:8.10")
    p.add_argument("--valkey-image", default="docker.io/valkey/valkey:9.0.1")
    p.add_argument("--dragonfly-image", default="docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.1")
    p.add_argument("--requests", type=int, default=100000)
    p.add_argument("--connections", type=int, default=8)
    p.add_argument("--pipeline", type=int, default=16)
    p.add_argument("--keys", type=int, default=1024)
    p.add_argument("--bytes", type=int, default=64)
    p.add_argument("--server-cpus", default="0")
    p.add_argument("--client-cpus", default="2")
    p.add_argument("--warmup", type=int, default=100000)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    if min(a.requests, a.connections, a.pipeline, a.keys, a.bytes, a.runs, a.warmup) < 1:
        p.error("workload parameters must be positive")
    a.out.write_text(json.dumps(measure(a), indent=2) + "\n", encoding="utf-8", newline="\n")
