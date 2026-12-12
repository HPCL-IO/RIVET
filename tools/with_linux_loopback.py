"""Run a command in a temporary user namespace, optionally with a private loopback."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--network", choices=["inherited", "private"], required=True)
    parser.add_argument("--record", type=Path, required=True)
    parser.add_argument("--parent-network", help=argparse.SUPPRESS)
    parser.add_argument("--parent-user", help=argparse.SUPPRESS)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.record.exists():
        parser.error("Choose a command and a new metadata file")
    net = os.readlink("/proc/self/ns/net")
    user = os.readlink("/proc/self/ns/user")
    if args.parent_network is None:
        unshare = ["unshare", "--user", "--map-root-user"]
        if args.network == "private":
            unshare.append("--net")
        os.execvp("unshare", [
            *unshare, sys.executable, str(Path(__file__).resolve()), "--network", args.network,
            "--record", str(args.record.resolve()), "--parent-network", net, "--parent-user", user,
            "--", *command,
        ])
    if user == args.parent_user or os.getuid() != 0:
        raise RuntimeError("Temporary user namespace was not created")
    private = net != args.parent_network
    if private != (args.network == "private"):
        raise RuntimeError("Unexpected network namespace")
    if private:
        links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
        if len(links) != 1 or links[0]["ifname"] != "lo":
            raise RuntimeError("Private network must contain only its new loopback interface")
        subprocess.run(["ip", "link", "set", "dev", "lo", "up"], check=True)
    link, = json.loads(subprocess.check_output(["ip", "-j", "link", "show", "dev", "lo"]))
    if "UP" not in link["flags"]:
        raise RuntimeError("Loopback interface is down")
    with args.record.open("x", encoding="utf-8") as f:
        json.dump({
            "network": args.network, "separate_user_namespace": True,
            "separate_network_namespace": private, "loopback": {
                k: link[k] for k in ("mtu", "qdisc", "flags", "txqlen") if k in link
            },
        }, f, indent=2)
        f.write("\n")
    os.execvp(command[0], command)


if __name__ == "__main__":
    main()
