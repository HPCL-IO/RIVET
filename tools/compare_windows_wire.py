"""Compare two Windows servers with the same response-validating wire_bench client."""
import argparse
import csv
import ctypes
from ctypes import wintypes
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def pin(pid, cpu):
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.SetProcessAffinityMask.argtypes = (wintypes.HANDLE, ctypes.c_size_t)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    handle = kernel.OpenProcess(0x0200, False, pid)  # PROCESS_SET_INFORMATION
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if not kernel.SetProcessAffinityMask(handle, 1 << cpu):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)


def measure(server, client, server_cpu, directory):
    with socket.socket() as resp, socket.socket() as native:
        resp.bind(("127.0.0.1", 0))
        native.bind(("127.0.0.1", 0))
        address = resp.getsockname()
        endpoints = [f"127.0.0.1:{sock.getsockname()[1]}" for sock in (resp, native)]
    env = {key: value for key, value in os.environ.items() if not key.startswith("RIVET_")}
    env.update(TOKIO_WORKER_THREADS="1", RIVET_REDIS_BIND=endpoints[0], RIVET_NATIVE_BIND=endpoints[1])
    with subprocess.Popen([server], cwd=directory, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            pin(proc.pid, server_cpu)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited during startup ({proc.returncode})")
                try:
                    with socket.create_connection(address, timeout=1) as sock:
                        sock.sendall(b"*1\r\n$4\r\nPING\r\n")
                        if sock.makefile("rb").readline() != b"+PONG\r\n":
                            raise ValueError("unexpected PING reply")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.025)
            else:
                raise TimeoutError("server startup")
            output = subprocess.check_output([client, *endpoints], cwd=directory, text=True, timeout=180)
            rows = list(csv.DictReader(io.StringIO(output)))
            expected = {(op, str(depth), protocol) for op in ("SET", "GET") for depth in (1, 64)
                        for protocol in ("RESP2", "RVT/1")}
            if len(rows) != 8 or {(r["operation"].upper(), r["depth"], r["protocol"]) for r in rows} != expected:
                raise ValueError("incomplete wire benchmark")
            return rows
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("baseline", "candidate", "client", "out"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--server-cpu", type=int, default=0)
    parser.add_argument("--client-cpu", type=int, default=2)
    args = parser.parse_args()
    if os.name != "nt":
        parser.error("requires Windows")
    width = 8 * ctypes.sizeof(ctypes.c_size_t)
    if args.server_cpu == args.client_cpu or any(n not in range(width) for n in (args.server_cpu, args.client_cpu)):
        parser.error("select two different logical CPUs in the current processor group")
    servers = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
    client = args.client.resolve()
    order = ["baseline", "candidate", "candidate", "baseline"]
    result = {"platform": "Windows", "logical_cpus": {"server": args.server_cpu, "client": args.client_cpu},
              "runtime_worker_threads": 1, "keys": 1024, "value_bytes": 64, "clients": 1,
              "passes_per_process": 5, "order": order, "sha256": {}, "results": []}
    for name, path in {**servers, "client": client}.items():
        with path.open("rb") as stream:
            result["sha256"][name] = hashlib.file_digest(stream, "sha256").hexdigest()
    pin(os.getpid(), args.client_cpu)
    for name in order:
        with tempfile.TemporaryDirectory() as directory:
            rows = measure(servers[name], client, args.server_cpu, directory)
        result["results"].append({"server": name, "rows": rows})
    args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
