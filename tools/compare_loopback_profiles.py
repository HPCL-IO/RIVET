"""Compare inherited and private Linux loopback using the same stock benchmark."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess
import sys


CASES = {1: (200_000, 65_536, 256), 16: (1_000_000, 1_024, 64), 64: (500_000, 1_024, 64)}


def measure(args, network, depth, full):
    count, keys, size = CASES[depth]
    rounds = 6 if full else 2
    prefix = f"net-{network}-{'full' if full else 'short'}-p{depth}"
    raw = args.output / f"{prefix}.json"
    meta = args.output / f"{prefix}-context.json"
    if not raw.exists():
        option = (["--dragonfly-network", "DragonflyEpoll300=epoll,300"] if depth == 1 else
                  ["--peer-hz", "Redis100=Redis,100"])
        cmd = [
            sys.executable, str(args.namespace_runner), "--network", network, "--record", str(meta),
            "--", sys.executable, str(args.runner), "--runtime", str(args.runtime), "--out", str(raw),
            "--rivet", f"RC2={args.rc2}", "--rivet", f"RC3={args.rc3}",
            "--rivet-setting", "RC3=TOKIO_WORKER_THREADS=1", "--rivet-poll-us", "RC3=300",
            "--peers", "Redis,Valkey,Dragonfly", "--valkey-package", "valkey-optimized", *option,
            "--server-cpus", "4", "--client-cpus", "6", "--connections", "8", "--pipeline", str(depth),
            "--keys", str(keys), "--value-bytes", str(size), "--warmup-pipeline", "64",
            "--full-warmup", "--verify-values", "--memory-samples", "--memory-gib", "8",
            "--requests", str(count if full else count // 2), "--rounds", str(rounds),
            "--balanced-order" if full else "--reverse-pairs",
        ]
        subprocess.run(cmd, check=True)
    d = json.loads(raw.read_text())
    context = json.loads(meta.read_text())
    p = d["parameters"]
    if (d["completed_rounds"] != rounds or p["requests"] != (count if full else count // 2)
            or p["connections"] != 8 or p["pipeline"] != depth or p["value_bytes"] != size
            or p["keys"] != keys or p["server_cpus"] != "4" or p["client_cpus"] != "6"
            or context["network"] != network or context["separate_network_namespace"] != (network == "private")
            or not context["separate_user_namespace"]):
        raise ValueError(f"Unexpected settings or incomplete dataset in {raw}")
    if not full and d["round_order"][0][::-1] != d["round_order"][1]:
        raise ValueError(f"Unexpected calibration order in {raw}")
    for server in d["servers"].values():
        if len(server["runs"]) != rounds or any(x["server_affinity"] != [[4]]
                or x["verified_value_reads"] != 8 or x["seeded_keys"] != keys for x in server["runs"]):
            raise ValueError(f"Unverified runs in {raw}")
    return d


def compare(inherited, private, op):
    def rates(result):
        return {label: statistics.median(run[op]["rps"] for run in server["runs"])
                for label, server in result["servers"].items()}
    old, new = map(rates, (inherited, private))
    peers = set(old) - {"RC2", "RC3"}
    old_peer = max(peers, key=old.get)
    new_peer = max(peers, key=new.get)
    return {
        "inherited_rps": old["RC3"], "private_rps": new["RC3"],
        "inherited_fastest_peer": old_peer, "inherited_peer_rps": old[old_peer],
        "private_fastest_peer": new_peer, "private_peer_rps": new[new_peer],
        "rc3_change": new["RC3"] / old["RC3"] - 1,
        "peer_ratio_change": (new["RC3"] / new[new_peer]) / (old["RC3"] / old[old_peer]) - 1,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runtime", required=True, type=Path)
    ap.add_argument("--rc2", required=True)
    ap.add_argument("--rc3", required=True)
    ap.add_argument("--output", required=True, type=Path)
    ap.add_argument("--runner", type=Path, default=Path(__file__).with_name("compare_linux_processes.py"))
    ap.add_argument("--namespace-runner", type=Path, default=Path(__file__).with_name("with_linux_loopback.py"))
    args = ap.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    decision = {"threshold": 0.05, "operations": {}, "full_private": False}
    for depth in CASES:
        order = ["private", "inherited"] if depth == 16 else ["inherited", "private"]
        results = {kind: measure(args, kind, depth, False) for kind in order}
        for op in ("SET", "GET"):
            row = compare(results["inherited"], results["private"], op)
            decision["operations"][f"P{depth} {op}"] = row
            print(depth, op, f"RC3 {row['rc3_change']:+.1%}, peer ratio {row['peer_ratio_change']:+.1%}", flush=True)
    decision["full_private"] = any(max(r["rc3_change"], r["peer_ratio_change"]) > decision["threshold"]
                                   for r in decision["operations"].values())
    (args.output / "net-decision.json").write_text(json.dumps(decision, indent=2) + "\n")
    if decision["full_private"]:
        for depth in CASES:
            measure(args, "private", depth, True)


if __name__ == "__main__":
    main()
