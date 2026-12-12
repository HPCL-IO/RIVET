"""Compare two Linux Rivet releases on checked sorted-set reads and score updates."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import statistics
import tempfile
import time

import redis

from verify_network import port, process, wait_for

MODES = ("range", "nearby", "random", "bulk")
BATCH = 32
KEYS = 2048


def workload(mode):
    rng = random.Random(9912)
    scores = {str(i).encode(): float(2 * i) for i in range(KEYS)}
    ordered = sorted(scores.items(), key=lambda row: (row[1], row[0]))
    commands, expected = [], []
    for i in range(256 if mode == "bulk" else 20480):
        pos = rng.randrange(KEYS)
        if mode == "range":
            commands.append(("ZRANGE", "z", pos, pos + 3, "WITHSCORES"))
            expected.append([item for key, score in ordered[pos:pos + 4]
                             for item in (key, str(int(score)).encode())])
            continue
        args = ["ZADD", "z"]
        if mode == "bulk":
            for _ in range(512):
                score = rng.randrange(KEYS)
                member = str(rng.randrange(KEYS)).encode()
                args.extend((score, member))
                scores[member] = float(score)
        else:
            score = 2 * pos + (i % 4) * 0.25 if mode == "nearby" else rng.randrange(KEYS)
            member = str(pos).encode()
            args.extend((score, member))
            scores[member] = float(score)
        commands.append(args)
        expected.append(0)
    return commands, expected, sorted(scores.items(), key=lambda row: (row[1], row[0]))


def cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def measure(binary, root, mode, commands, expected, final):
    resp, native = port(), port()
    while native == resp:
        native = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "TOKIO_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{resp}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               TOKIO_WORKER_THREADS="1", RIVET_NETWORK_BACKEND="tokio", RIVET_NETWORK_POLL_US="0")
    with process(binary, [], env, root / "server.log") as child, redis.Redis(
            host="127.0.0.1", port=resp, protocol=2, socket_timeout=10) as control:
        wait_for(control.ping, [child])
        assert control.zadd("z", {str(i): 2 * i for i in range(KEYS)}) == KEYS
        wire = redis.Connection(host="127.0.0.1", port=resp, protocol=2, socket_timeout=10)
        try:
            wire.connect()
            batches = [wire.pack_commands(commands[i:i + BATCH]) for i in range(0, len(commands), BATCH)]
            elapsed = time.perf_counter()
            used = cpu(child.pid)
            for index, packed in enumerate(batches):
                wire.send_packed_command(packed)
                for j in range(BATCH):
                    assert wire.read_response() == expected[index * BATCH + j], (mode, index, j)
            used = cpu(child.pid) - used
            elapsed = time.perf_counter() - elapsed
        finally:
            wire.disconnect()
        actual = control.zrange("z", 0, -1, withscores=True)
        assert actual == final
        return dict(cpu_s=used, elapsed_s=elapsed, verified_commands=len(commands), verified_members=len(actual),
                    ordered_sha256=hashlib.sha256(repr(actual).encode()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    bins = {k: getattr(args, k).resolve(strict=True) for k in ("before", "after")}
    report = dict(sha256={k: hashlib.sha256(file.read_bytes()).hexdigest() for k, file in bins.items()},
                  batch=BATCH, keys=KEYS, seed=9912, affinity=sorted(os.sched_getaffinity(0)), samples={}, summary={})
    with tempfile.TemporaryDirectory() as folder:
        for mode in MODES:
            plan = workload(mode)
            samples = []
            for which in ("before", "after", "after", "before"):
                row = measure(bins[which], Path(folder), mode, *plan)
                samples.append(dict(release=which, **row))
            assert len({s["ordered_sha256"] for s in samples}) == 1
            report["samples"][mode] = samples
            summary = {}
            for metric in ("elapsed_s", "cpu_s"):
                before, after = (statistics.median(s[metric] for s in samples if s["release"] == which)
                                 for which in bins)
                summary[metric] = dict(before=before, after=after, speedup=before / after if after else None)
            report["summary"][mode] = summary
            print(mode, summary, flush=True)
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(report, file, indent=2)
        file.write("\n")


if __name__ == "__main__":
    main()
