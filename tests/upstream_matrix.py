"""Measure unmodified upstream functional units on a fresh instance of each server."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import time

from verify_network import port


UNITS = """unit/bitfield unit/bitops unit/geo unit/hyperloglog unit/type/incr unit/type/string
unit/type/list unit/type/list-2 unit/type/list-3 unit/type/set unit/type/hash unit/type/hash-field-expire
unit/type/zset unit/type/stream unit/type/stream-cgroups unit/keyspace unit/scan unit/sort unit/multi
unit/expire unit/functions unit/scripting unit/pubsub unit/pubsubshard unit/tracking unit/info
unit/slowlog unit/latency-monitor unit/quit unit/wait unit/maxmemory unit/dump unit/acl unit/auth""".split()


def stop(proc):
    if proc.poll() is None:
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
        proc.wait(10)


def execute(args, unit, reference):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
        rp, np = port(), port()
        while np == rp:
            np = port()
        env.update(
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
            RIVET_SNAPSHOT=str(root / "state.rvt"),
            RIVET_ENABLE_DEBUG="1",
        )
        if args.redis_compat and not reference:
            env["RIVET_REDIS_COMPAT"] = "8.0"
        start = (
            [
                args.redis_server,
                "--bind",
                "127.0.0.1",
                "--port",
                str(rp),
                "--save",
                "",
                "--appendonly",
                "no",
                "--enable-debug-command",
                "yes",
            ]
            if reference
            else [args.server]
        )
        label = "reference" if reference else "rivet"
        log = args.logs / (unit.replace("/", "-") + "-" + label + ".log")
        with (root / "server.log").open("wb") as output:
            server = subprocess.Popen(
                start,
                cwd=root,
                env=env,
                stdout=output,
                stderr=output,
                start_new_session=os.name == "posix",
            )
            try:
                end = time.monotonic() + 10
                while True:
                    if server.poll() is not None or time.monotonic() > end:
                        raise RuntimeError(
                            (root / "server.log").read_text(errors="replace")[-1000:]
                        )
                    try:
                        with socket.create_connection(("127.0.0.1", rp), 0.5) as sock:
                            sock.sendall(b"PING\r\n")
                            if sock.recv(32) == b"+PONG\r\n":
                                break
                    except OSError:
                        time.sleep(0.05)
                cmd = [
                    args.tclsh,
                    "tests/test_helper.tcl",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(rp),
                    "--clients",
                    "1",
                    "--timeout",
                    str(args.timeout),
                    "--dont-clean",
                    "--dont-pre-clean",
                    "--single",
                    unit,
                ]
                with log.open("wb") as result:
                    suite = subprocess.Popen(
                        cmd,
                        cwd=args.redis_source,
                        stdout=result,
                        stderr=result,
                        start_new_session=os.name == "posix",
                    )
                    try:
                        code = suite.wait(args.timeout + 15)
                    except subprocess.TimeoutExpired:
                        stop(suite)
                        code = 124
            finally:
                stop(server)
        data = re.sub(r"\x1b\[[0-9;]*m", "", log.read_text(errors="replace"))
        rows = {"ok": [], "err": [], "skip": [], "ignore": []}
        for kind, name in re.findall(r"^\[(ok|err|skip|ignore)\]: (.*)$", data, re.M):
            name = re.sub(r" \(\d+ ms\)$", "", name).split(" in tests/")[0].strip()
            rows[kind].append(name)
        exception = re.search(r"^\[exception\]: (.*)$", data, re.M)
        return rows, {
            "exit": code,
            **{k: len(v) for k, v in rows.items()},
            "exception": exception[1][:220] if exception else None,
        }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    p.add_argument("--redis-server", default="redis-server")
    p.add_argument("--redis-source", type=Path, required=True)
    p.add_argument("--tclsh", default="tclsh")
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--logs", type=Path, required=True)
    p.add_argument("--rivet-revision", required=True)
    p.add_argument("--redis-compat", action="store_true",
                   help="use the documented Redis 8.0 compatibility profile on Rivet")
    p.add_argument("--timeout", type=int, default=90)
    p.add_argument("--unit", action="append")
    p.add_argument("--scope", choices=("selected", "functional"), default="selected")
    args = p.parse_args()
    args.server = args.server.resolve()
    args.redis_source = args.redis_source.resolve()
    args.logs.mkdir(parents=True, exist_ok=True)
    source = subprocess.check_output(
        ["git", "-C", args.redis_source, "rev-parse", "HEAD"], text=True
    ).strip()
    report = {"upstream": source, "rivet_revision": args.rivet_revision, "units": {}}
    if args.redis_compat:
        report["profile"] = {"RIVET_REDIS_COMPAT": "8.0"}
    if args.unit:
        units = args.unit
    elif args.scope == "functional":
        dirs = ("unit", "unit/type", "unit/cluster", "integration")
        excluded = {
            "unit/violations",
            "integration/corrupt-dump",
            "integration/corrupt-dump-fuzzer",
        }
        root = args.redis_source / "tests"
        units = sorted(
            name
            for directory in dirs
            for file in (root / directory).glob("*.tcl")
            if (name := file.relative_to(root).with_suffix("").as_posix())
            not in excluded
        )
    else:
        units = UNITS
    for unit in units:
        if not (args.redis_source / "tests" / (unit + ".tcl")).is_file():
            raise ValueError(f"unknown upstream unit: {unit}")
        ref, summary_ref = execute(args, unit, True)
        own, summary_own = execute(args, unit, False)
        passed = sum((Counter(ref["ok"]) & Counter(own["ok"])).values())
        report["units"][unit] = {
            "redis": summary_ref,
            "rivet": summary_own,
            "matching_passes": passed,
        }
        items = report["units"].values()
        report["baseline_passes"] = sum(v["redis"]["ok"] for v in items)
        report["matching_passes"] = sum(v["matching_passes"] for v in items)
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(
            f"{unit}: {passed}/{len(ref['ok'])} reference-passing cases; RIVET harness {summary_own['exit']}",
            flush=True,
        )


if __name__ == "__main__":
    main()
