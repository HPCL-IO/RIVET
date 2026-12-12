"""Recompute the six-round standalone comparison from individual process measurements."""

import argparse
from datetime import datetime
import json
import math
from pathlib import Path
from statistics import median


ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = {1: (200_000, 65_536, 256), 16: (1_000_000, 1_024, 64), 64: (500_000, 1_024, 64)}
TARGET = 1.20


def require(test, reason):
    if not test:
        raise ValueError(reason)


def identity(server):
    return server["sha256"], server["version"], server["environment"]


def check_order(order, servers):
    n = len(servers)
    require(len(order) == n and all(len(row) == n and set(row) == set(servers) for row in order),
            "incomplete round order")
    require(all(len(set(column)) == n for column in zip(*order)), "unbalanced run positions")
    pairs = {pair for row in order for pair in zip(row, row[1:])}
    require(len(pairs) == n * (n - 1), "unbalanced adjacent runs")


def check_workload(data, depth, release_sha):
    requests, keys, size = WORKLOADS[depth]
    settings = dict(pipeline=depth, requests=requests, rounds=6, keys=keys, value_bytes=size,
                    connections=8, threads=1, warmup=max(100_000, 12 * keys), warmup_pipeline=64,
                    server_cpus="4", client_cpus="6", memory_gib=8, full_warmup=True, changing_values=False)
    require(all(data["parameters"][k] == v for k, v in settings.items()), "workload mismatch")
    require(data["completed_rounds"] == 6, "incomplete run")
    topo = data["cpu_topology"]
    require(topo["4"]["core_id"] != topo["6"]["core_id"], "overlapping cores")
    extra = "DragonflyEpoll300" if depth == 1 else "Redis100"
    options = ["--shard_thread_busy_polling_usec=300", "--force_epoll"] if depth == 1 else ["--hz", "100"]
    peers = ["Redis", "Valkey", "Dragonfly", extra]
    servers = data["servers"]
    require(set(servers) == {"RC2", "Candidate", *peers}, "participant mismatch")
    require(servers[extra]["network_options"] == options, "peer tuning mismatch")
    require(servers[extra]["sha256"] == servers[peers[2 if depth == 1 else 0]]["sha256"],
            "peer executable mismatch")
    require(servers["Candidate"]["sha256"] == release_sha, "candidate SHA-256 mismatch")
    order = data["round_order"]
    check_order(order, servers)
    require(all(len(s["runs"]) == 6 for s in servers.values()), "incomplete server runs")
    end = None
    for i, row in enumerate(order):
        for name in row:
            run = servers[name]["runs"][i]
            require(run["seeded_keys"] == keys and run["verified_value_reads"] == 8, "unverified keyspace")
            require(run["server_affinity"] == [[4]], "server CPU mismatch")
            for command in ("SET", "GET"):
                sample = run[command]
                start = datetime.fromisoformat(sample["started_utc"])
                require(end is None or start >= end, "overlapping or misordered runs")
                end = datetime.fromisoformat(sample["finished_utc"])
                require(start < end, "invalid timing")
                for field in ("rps", "p99_latency_ms", "wall_s"):
                    require(math.isfinite(sample[field]) and sample[field] > 0, "invalid " + field)
    results = []
    for command in ("SET", "GET"):
        rates = {n: [r[command]["rps"] for r in s["runs"]] for n, s in servers.items()}
        fastest = max(peers, key=lambda n: median(rates[n]))
        reference = median(rates[fastest])
        candidate = median(rates["Candidate"])
        paired = [v / max(rates[p][i] for p in peers) for i, v in enumerate(rates["Candidate"])]
        p99 = median(r[command]["p99_latency_ms"] for r in servers["Candidate"]["runs"])
        results.append((depth, command, candidate, fastest, reference, candidate / reference,
                        p99, sum(r >= TARGET for r in paired)))
    return results


def compare(documents, release_sha):
    require(len(documents) == len(WORKLOADS), "expected exactly three documents")
    rows = []
    first = documents[0]
    for depth, data in zip(WORKLOADS, documents):
        for key in ("client_sha256", "client_version", "kernel", "arch", "cpu_model", "cpu_topology"):
            require(data[key] == first[key], "mixed client or host")
        for name in ("Candidate", "RC2", "Redis", "Valkey", "Dragonfly"):
            require(identity(data["servers"][name]) == identity(first["servers"][name]),
                    "changed server or environment for " + name)
        rows.extend(check_workload(data, depth, release_sha))
    return rows


def read_samples(prefix):
    return [json.loads(Path(f"{prefix}-p{depth}.json").read_bytes()) for depth in WORKLOADS]


def compare_hosts(primary, secondary, digest):
    left, right = compare(primary, digest), compare(secondary, digest)
    require(primary[0]["cpu_model"] != secondary[0]["cpu_model"], "identical CPU models")
    for first, second in zip(primary, secondary):
        require(first["client_sha256"] == second["client_sha256"], "different benchmark clients")
        for name, server in first["servers"].items():
            other = second["servers"][name]
            require(server["sha256"] == other["sha256"], "different executable for " + name)
            require(server["environment"] == other["environment"], "different settings for " + name)
    return left, right


def report_latency(documents):
    print("Depth Command Candidate_p99_ms Lowest_peer_p99_ms Peer Reduction")
    for depth, document in zip(WORKLOADS, documents):
        for op in ("SET", "GET"):
            latencies = {n: median(r[op]["p99_latency_ms"] for r in s["runs"])
                         for n, s in document["servers"].items()}
            name = min(latencies.keys() - {"Candidate", "RC2"}, key=lambda n: (latencies[n], n))
            candidate, best = latencies["Candidate"], latencies[name]
            print(f"{depth} {op} {candidate:.3f} {best:.3f} {name} {1 - candidate/best:+.1%}")


def report_rates(rows):
    print("Depth Command Candidate/s Peer Peer/s Lead p99_ms Paired_at_target")
    for depth, cmd, rate, name, ref, ratio, p99, pairs in rows:
        print(f"{depth} {cmd} {rate:,.0f} {name} {ref:,.0f} {ratio - 1:+.1%} {p99:.3f} {pairs}/6")
    passed = sum(row[5] >= TARGET for row in rows)
    print(f"{passed}/{len(rows)} medians reached the {TARGET - 1:.0%} target")
    return passed == len(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path,
                        default=ROOT / "benches/results/ryzen-7945hx/rc3-deee0a3e")
    parser.add_argument("--release", type=Path, default=ROOT / "tests/results/release-deee0a3e.json")
    parser.add_argument("--second-prefix", type=Path, help="require matching binaries on a second CPU model")
    parser.add_argument("--latency", action="store_true", help="compare p99 independently of throughput")
    parser.add_argument("--require-target", action="store_true")
    args = parser.parse_args()
    docs = read_samples(args.prefix)
    digest = json.loads(args.release.read_bytes())["linux"]["server_sha256"]
    if args.second_prefix:
        second = read_samples(args.second_prefix)
        reports = zip((docs, second), compare_hosts(docs, second, digest))
    else:
        reports = [(docs, compare(docs, digest))]
    reached = True
    for data, rows in reports:
        print(data[0]["cpu_model"])
        reached &= report_rates(rows)
        if args.latency:
            report_latency(data)
    if args.require_target and not reached:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
