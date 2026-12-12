"""Compare dense PFCOUNT paths in one release binary over a pipelined RESP socket."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
from statistics import median
import tempfile
import time

import redis
from verify_network import port, process, wait_for_port


def benchmark(server, folder):
    primary, native = port(), port()
    while primary == native:
        native = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{primary}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_ENABLE_DEBUG="1", TOKIO_WORKER_THREADS="2")
    with process(server, [], env, folder / "server.log") as child:
        wait_for_port(primary, [child])
        client = redis.Redis(host="127.0.0.1", port=primary, socket_timeout=5)
        keys = [f"h{n}" for n in range(8)]
        for key in keys:
            client.pfadd(key, *(f"{key}/{i}" for i in range(8192)))
            if client.execute_command("PFDEBUG", "ENCODING", key) != b"dense":
                raise ValueError("expected dense HyperLogLog")
        depth, batches = 16, 100
        expected = client.pfcount(*keys)
        reply = f":{expected}\r\n".encode() * depth
        request = ("PFCOUNT " + " ".join(keys) + "\r\n").encode() * depth
        rounds = []
        with socket.create_connection(("127.0.0.1", primary), timeout=5) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with sock.makefile("rb") as stream:
                for i in range(6):
                    sample = {}
                    for mode in (("OFF", "ON") if i % 2 == 0 else ("ON", "OFF")):
                        client.execute_command("PFDEBUG", "SIMD", mode)
                        for j in range(5 + batches):
                            if j == 5:
                                start = time.perf_counter_ns()
                            sock.sendall(request)
                            if stream.read(len(reply)) != reply:
                                raise ValueError("PFCOUNT replies diverged")
                        sample[mode] = round(depth * batches * 1e9 / (time.perf_counter_ns() - start), 1)
                    rounds.append(sample)
        client.close()
    return dict(server_sha256=hashlib.sha256(server.read_bytes()).hexdigest(),
                dense_keys=len(keys), pipeline_depth=depth, requests_per_sample=batches * depth,
                estimated_cardinality=expected, requests_per_second=rounds,
                median={k: median(s[k] for s in rounds) for k in ("OFF", "ON")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(benchmark(args.server.resolve(), Path(tmp)), indent=2))
