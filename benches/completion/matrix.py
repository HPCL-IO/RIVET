"""Measure matching single-threaded TCP server loops against checked pipelined commands."""
import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import platform
import socket
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "p1-client"))
from run import canary, drivers, pressure


def request(*argv):
    return b"*%d\r\n" % len(argv) + b"".join(
        b"$%d\r\n" % len(arg) + arg + b"\r\n" for arg in argv
    )


def expect(sock, reply):
    received = bytearray()
    while len(received) < len(reply):
        part = sock.recv(min(65536, len(reply) - len(received)))
        if not part:
            raise RuntimeError("Server closed before the complete response")
        received.extend(part)
    if received != reply:
        raise RuntimeError("Response did not match the requested bytes")


def ping(sock):
    sock.sendall(request(b"PING"))
    expect(sock, b"+PONG\r\n")


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def launch(args, backend, spin, counters):
    port = free_port()
    child = subprocess.Popen(
        ["taskset", "-c", str(args.server_cpu), str(args.server), backend, str(port), str(spin)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        for _ in range(200):
            if child.poll() is not None:
                raise RuntimeError(child.stderr.read())
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1) as sock:
                    ping(sock)
                break
            except OSError:
                time.sleep(0.01)
        else:
            raise TimeoutError("Server did not become ready")
        observed = drivers(child.pid)
        if ("anon_inode:[io_uring]" in observed) != (backend != "epoll"):
            raise RuntimeError(f"Unexpected kernel driver {observed}")
        counters["kernel_drivers"] = observed
        counters["threads_at_start"] = [
            (task / "comm").read_text().strip()
            for task in Path(f"/proc/{child.pid}/task").iterdir()
        ]
        if len(counters["threads_at_start"]) != 1:
            raise RuntimeError("The completion probe started additional application threads")
        yield child, port
    finally:
        stop = time.monotonic()
        child.terminate()
        try:
            output, errors = child.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise
        counters["shutdown_seconds"] = time.monotonic() - stop
        if child.returncode:
            raise RuntimeError(f"{backend} exited with {child.returncode}: {errors}")
        counters["server_events"] = json.loads(output)


def check(args, backend):
    counters = {}
    idle = []
    try:
        with launch(args, backend, 300, counters) as (_, port):
            address = ("127.0.0.1", port)
            with socket.create_connection(address, timeout=4) as sock:
                value = bytes(range(256)) * 600
                frame = request(b"SET", b"fragment", value)
                for offset in range(0, len(frame), 197):
                    sock.sendall(frame[offset:offset + 197])
                expect(sock, b"+OK\r\n")
                bulk = b"$%d\r\n" % len(value) + value + b"\r\n"
                sock.sendall(request(b"GET", b"fragment"))
                expect(sock, bulk)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 128 * 1024)
                sock.sendall(request(b"GET", b"fragment") * 20)
                time.sleep(0.02)
                with socket.create_connection(address, timeout=2) as other:
                    ping(other)
                for _ in range(20):
                    expect(sock, bulk)
                sock.sendall(request(b"PING") + request(b"GET", b"absent"))
                sock.shutdown(socket.SHUT_WR)
                expect(sock, b"+PONG\r\n$-1\r\n")
                if sock.recv(1):
                    raise RuntimeError("Expected EOF after draining replies")
            for _ in range(32):
                sock = socket.create_connection(address, timeout=2)
                idle.append(sock)
                ping(sock)
    finally:
        for sock in idle:
            sock.close()
    return counters


def measure(args, backend, server_poll, client_poll, clients, depth, op, count):
    counters = {}
    with launch(args, backend, server_poll, counters) as (child, port):
        before = canary([args.server_cpu, args.client_cpu])
        pressure_before = pressure()
        command = [
            "taskset", "-c", str(args.client_cpu), str(args.client), str(port), op,
            str(count), "4096", "1024", str(clients), str(depth), str(client_poll), str(child.pid),
        ]
        sample = json.loads(subprocess.check_output(command, text=True, timeout=120))
        after = canary([args.server_cpu, args.client_cpu])
        sample.update(backend=backend, server_poll_us=server_poll, canary_before=before,
                      canary_after=after, cpu_pressure_before=pressure_before,
                      cpu_pressure_after=pressure())
    sample.update(counters)
    if sample["validated_final_keys"] != 1024:
        raise RuntimeError("Final state validation failed")
    if sample["server_events"]["commands"] != count + 4096 + 2 * 1024 + 1:
        raise RuntimeError("The server and client command counts disagree")
    return sample


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--client", required=True, type=Path)
    parser.add_argument("--library", required=True, type=Path)
    parser.add_argument("--server-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--backends", nargs="+", choices=["epoll", "ring", "multi", "defer"],
                        default=["epoll", "multi", "defer"])
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--one-client-requests", type=int, default=24576)
    parser.add_argument("--eight-client-requests", type=int, default=65536)
    parser.add_argument("--pipelined-requests", type=int, default=393216)
    args = parser.parse_args()
    if args.output.exists():
        parser.error(f"Output exists: {args.output}")
    if args.server_cpu == args.client_cpu or args.rounds < 1:
        parser.error("Select separate CPUs and at least one round")
    if len(set(args.backends)) != len(args.backends):
        parser.error("Duplicate backends")
    args.server = args.server.resolve(strict=True)
    args.client = args.client.resolve(strict=True)
    data = {
        "kernel": platform.release(), "server_cpu": args.server_cpu, "client_cpu": args.client_cpu,
        "rounds": args.rounds, "server_sha256": checksum(args.server),
        "client_sha256": checksum(args.client), "rivet_library_sha256": checksum(args.library),
        "checks": {mode: check(args, mode) for mode in args.backends}, "samples": [],
    }
    scenarios = [(1, 1), (8, 1), (8, 16), (8, 64)]
    for rnd in range(args.rounds):
        rotate = rnd % len(scenarios)
        for ci, (clients, depth) in enumerate(scenarios[rotate:] + scenarios[:rotate]):
            count = args.one_client_requests
            if clients > 1:
                count = args.eight_client_requests if depth == 1 else args.pipelined_requests
            policies = [(0, 0), (300, 75)]
            operations = ["set", "get"]
            if rnd % 2:
                policies.reverse()
                operations.reverse()
            for i, (server_poll, client_poll) in enumerate(policies):
                for j, op in enumerate(operations):
                    first = (rnd + i + j + ci) % len(args.backends)
                    order = args.backends[first:] + args.backends[:first]
                    if (rnd + i + j) % 2 and len(order) > 2:
                        order.reverse()
                    for mode in order:
                        sample = measure(args, mode, server_poll, client_poll, clients, depth, op, count)
                        sample["round"] = rnd + 1
                        data["samples"].append(sample)
                        staged = args.output.with_suffix(".tmp")
                        staged.write_text(json.dumps(data, indent=2) + "\n")
                        staged.replace(args.output)
            print(f"round {rnd + 1}, {clients} clients, depth {depth}", flush=True)


if __name__ == "__main__":
    main()
