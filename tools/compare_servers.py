"""Measure standalone RESP servers on container loopback using redis-benchmark."""
import argparse
import csv
import io
import json
from pathlib import Path
import statistics
import subprocess
import time
import uuid


def measure(args):
    def run(*argv, timeout=120, check=True):
        result = subprocess.run([args.runtime, *argv], capture_output=True, text=True,
                                check=False, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip())
        return result.stdout.strip()

    host = json.loads(run("info", "--format", "json"))["host"]
    data = {"host": {k: host.get(k) for k in ("arch", "cpus", "kernel", "os", "memTotal")},
            "requests": args.requests, "connections": args.connections, "pipeline": args.pipeline,
            "keyspace": args.keys, "value_bytes": args.bytes, "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus, "client_image": args.redis_image, "servers": {}}
    configs = [
        ("RIVET", args.rivet_image, ["rivet-server"]),
        ("Redis", args.redis_image, ["redis-server", "--save", "", "--appendonly", "no"]),
        ("Valkey", args.valkey_image, ["valkey-server", "--save", "", "--appendonly", "no"]),
        ("Dragonfly", args.dragonfly_image, ["dragonfly", "--force_epoll", "--proactor_threads=1",
                                             "--maxmemory=256mb", "--bind=127.0.0.1", "--port=6379"]),
    ]
    for label, image, server_args in configs:
        name = "rivet-benchmark-" + uuid.uuid4().hex
        image_id = run("image", "inspect", image, "--format", "{{.Id}}")
        try:
            run("run", "-d", "--name", name, "--network", "none", "--entrypoint", "taskset",
                "--tmpfs", "/data", image, "-c", args.server_cpus, *server_args)
            client = ["run", "--rm", "--network", "container:" + name,
                      "--entrypoint", "taskset", args.redis_image, "-c", args.client_cpus]
            for _ in range(10):
                if run(*client, "redis-cli", "-p", "6379", "ping", check=False) == "PONG":
                    break
                time.sleep(0.2)
            else:
                raise RuntimeError(f"{label} startup failed: {run('logs', name, check=False)}")
            bench = [*client, "redis-benchmark", "--csv", "-h", "127.0.0.1", "-p", "6379",
                     "-c", str(args.connections), "-P", str(args.pipeline),
                     "-d", str(args.bytes), "-r", str(args.keys)]
            run(*bench, "-t", "set", "-n", str(max(args.requests, args.keys * 12)))
            runs = []
            for _ in range(args.runs):
                out = run(*bench, "-t", "set,get", "-n", str(args.requests))
                samples = list(csv.DictReader(io.StringIO(out)))
                if {row.get("test") for row in samples} != {"SET", "GET"}:
                    raise RuntimeError(f"Unexpected benchmark results for {label}: {out}")
                runs.append({row["test"]: {k: float(v) for k, v in row.items() if k != "test"} for row in samples})
            data["servers"][label] = {"image": image, "id": image_id, "args": server_args, "runs": runs,
                "median_rps": {op: statistics.median(run[op]["rps"] for run in runs) for op in ("SET", "GET")}}
            print(label, data["servers"][label]["median_rps"], flush=True)
        finally:
            run("rm", "-f", name, check=False)
    return data


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", default="podman")
    p.add_argument("--rivet-image", required=True)
    p.add_argument("--redis-image", default="docker.io/library/redis:8.10")
    p.add_argument("--valkey-image", default="docker.io/valkey/valkey:9.0.1")
    p.add_argument("--dragonfly-image", default="docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.1")
    p.add_argument("--requests", type=int, default=100000)
    p.add_argument("--connections", type=int, default=8)
    p.add_argument("--pipeline", type=int, default=16)
    p.add_argument("--keys", type=int, default=1024)
    p.add_argument("--bytes", type=int, default=64)
    p.add_argument("--server-cpus", default="0")
    p.add_argument("--client-cpus", default="1")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    if min(a.requests, a.connections, a.pipeline, a.keys, a.bytes, a.runs) < 1:
        p.error("workload parameters must be positive")
    a.out.write_text(json.dumps(measure(a), indent=2) + "\n", encoding="utf-8")
