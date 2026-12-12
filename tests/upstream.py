"""Run unmodified Redis Tcl test units against a disposable RIVET process."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile

import redis
from verify_network import port, process, wait_for


def run(server, source, tcl, units):
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    rp, np = port(), port()
    while np == rp:
        np = port()
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}")
    version = subprocess.check_output(["git", "-C", source, "rev-parse", "HEAD"], text=True).strip()
    args = [tcl, "tests/test_helper.tcl", "--host", "127.0.0.1", "--port", str(rp),
            "--clients", "1", "--timeout", "60", "--dont-clean", "--dont-pre-clean"]
    for unit in units:
        args.extend(["--single", unit])
    with tempfile.TemporaryDirectory() as tmp:
        with process(server, [], env, Path(tmp) / "server.log") as child:
            wait_for(redis.Redis(port=rp, protocol=2).ping, [child])
            result = subprocess.run(args, cwd=source, env=env, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, errors="replace")
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout)
    print(output)
    counts = {s: len(re.findall(r"^\[" + s + r"\]:", output, re.M)) for s in ["ok", "err", "skip", "ignore"]}
    tested = counts["ok"] + counts["err"]
    rate = f"{counts['ok'] / tested:.2%}" if tested else "unavailable"
    print(f"Redis {version}, units {', '.join(units) or 'all'}, harness exit {result.returncode}, "
          f"pass rate among executed assertions {rate}, {counts}")
    return result.returncode if tested else 2


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--redis-source", type=Path, required=True)
    p.add_argument("--tclsh", default="tclsh")
    p.add_argument("--unit", action="append", default=[])
    a = p.parse_args()
    raise SystemExit(run(a.server.resolve(), a.redis_source.resolve(), a.tclsh, a.unit))
