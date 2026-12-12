"""Recompute the four-process comparison using the shared completion clock."""

import argparse
import json
import math
from pathlib import Path
from statistics import median

from check_ryzen_matrix import ROOT, check_order, require


def check_sample(row, depth, rnd, op, label, cpus):
    count, keys, size = (400_000, 65_536, 256) if depth == 1 else (4_000_000, 1024, 64)
    require((row["round"], row["label"], row["op"]) == (rnd, label, op), "misordered sample")
    require((row["commands"], row["keys"], row["validated_keys"], row["value_bytes"]) ==
            (count, keys, keys, size), "incomplete workload or readback")
    minimum = 0.9 * keys * (1 - math.exp(-count / keys)) if op == "SET" else keys
    require(minimum <= row["stock_values"] <= keys, "unexpected readback count")
    clients = row["clients"]
    require([c["cpu"] for c in clients] == cpus, "client affinity mismatch")
    for index, client in enumerate(clients):
        require(client["commands"] * len(cpus) == count, "unequal client load")
        require(client["seed"] == 12341 + (rnd - 1) * 256 + index, "client seed mismatch")
        require(0 < client["wall_ns"] <= row["parallel_wall_ns"], "invalid client time")
        require(0 < client["p99_latency_ms"] <= client["max_latency_ms"], "invalid latency")
    p99 = [c["p99_latency_ms"] for c in clients]
    require((min(p99), max(p99)) == (row["min_client_p99_ms"], row["max_client_p99_ms"]),
            "client p99 range mismatch")
    elapsed = max(c["wall_ns"] for c in clients)
    require(elapsed == row["parallel_wall_ns"], "missing final process exit")
    rate = count * 1e9 / elapsed
    require(math.isclose(row["rps"], rate, rel_tol=1e-12), "rate disagrees with shared clock")
    return rate


def compare(documents, digest):
    first = documents[0]
    require(first["sha256"]["RIVET"] == digest, "release digest mismatch")
    require(first["independent_clients"] and first["connections"] == 8 and
            first["rounds"] == 6 and first["client_threads"] == 1 and
            first["server_cpu"] == 4 and first["client_cpus"] == [6, 8, 10, 12] and
            first["poll_us"] == 300 and first["memory_gib"] == 8, "unexpected configuration")
    results = []
    require([d for doc in documents for d in doc["depths"]] == [1, 16, 64], "missing workload")
    for doc in documents:
        for key in ("kernel", "cpu_model", "sha256", "server_cpu", "client_cpus", "poll_us",
                    "independent_clients", "connections", "rounds", "client_threads", "memory_gib"):
            require(doc[key] == first[key], "inconsistent " + key)
        require(len(doc["samples"]) == 72 * len(doc["depths"]), "incomplete sample count")
        for depth in doc["depths"]:
            peers = ["Redis", "Valkey", "Dragonfly", "Dragonfly/epoll300" if depth == 1 else "Redis/100"]
            labels = ["RIVET", "epoll", *peers]
            require(doc["participants"] == labels, "participant mismatch")
            rows = [row for row in doc["samples"] if row["depth"] == depth]
            require(len(rows) == 72, "incomplete depth")
            require(len({r["payload_sha256"] for r in rows}) == 1, "mixed payloads")
            order = [[row["label"] for row in rows[i:i+12:2]] for i in range(0, 72, 12)]
            check_order(order, labels)
            rates = {op: {name: [] for name in labels} for op in ("SET", "GET")}
            for i, row in enumerate(rows):
                rnd, pos = divmod(i, 12)
                op = ("SET", "GET")[(i + rnd) % 2]
                label = order[rnd][pos // 2]
                rate = check_sample(row, depth, rnd + 1, op, label, doc["client_cpus"])
                rates[op][label].append(rate)
            for op, samples in rates.items():
                peer = max(peers, key=lambda name: median(samples[name]))
                results.append((depth, op, median(samples["RIVET"]), peer, median(samples[peer])))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path, default=ROOT /
                        "benches/results/ryzen-7945hx/independent-clients/four-process-private")
    parser.add_argument("--release", type=Path, default=ROOT / "tests/results/release-deee0a3e.json")
    args = parser.parse_args()
    docs = [json.loads(Path(f"{args.prefix}-{name}.json").read_bytes()) for name in ("p1", "deep")]
    sha = json.loads(args.release.read_bytes())["linux"]["server_sha256"]
    for depth, op, rate, peer, reference in compare(docs, sha):
        print(f"P{depth} {op} {rate:,.0f}/s vs {peer} {reference:,.0f}/s {rate/reference-1:+.1%}")
