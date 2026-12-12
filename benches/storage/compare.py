"""Compare the same private database operations in two local git revisions."""
import argparse
import ctypes
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
PROBE = Path(__file__).with_name("db_probe.rs")
TEST = "server::db::measurement::keyspace_sample"
ORDER = ("baseline", "candidate", "candidate", "baseline",
         "candidate", "baseline", "baseline", "candidate")


def output(*args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def pin(cpu):
    if sys.platform == "win32":
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.GetCurrentProcess.restype = ctypes.c_void_p
        kernel.SetProcessAffinityMask.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        if cpu >= ctypes.sizeof(ctypes.c_size_t) * 8:
            raise ValueError("CPU is outside the current Windows processor group")
        if not kernel.SetProcessAffinityMask(kernel.GetCurrentProcess(), 1 << cpu):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.sched_setaffinity(0, {cpu})


def build(workspace, revision, label, target, artifact_dir, env):
    subprocess.run(["git", "checkout", "--quiet", "--detach", revision], cwd=workspace, check=True)
    module = workspace / "src/server/db.rs"
    original = module.read_bytes()
    probe = workspace / "src/server/db/measurement.rs"
    if probe.exists():
        raise ValueError(f"probe module already exists in {revision}")
    try:
        shutil.copyfile(PROBE, probe)
        with module.open("ab") as source:
            source.write(b"\n#[cfg(test)]\nmod measurement;\n")
        command = ["cargo", "test", "--release", "--target", target, "--locked", "--lib",
                   "--features", "server,client", "--no-run", "--message-format=json-render-diagnostics"]
        result = subprocess.run(command, cwd=workspace, env=env, text=True, stdout=subprocess.PIPE, check=True)
        artifacts = (json.loads(line) for line in result.stdout.splitlines())
        binary = next(Path(item["executable"]) for item in artifacts
                      if item["reason"] == "compiler-artifact" and item["target"]["name"] == "rivet_kv"
                      and item.get("executable") and item["profile"]["test"])
        dest = artifact_dir / (label + binary.suffix)
        shutil.copy2(binary, dest)
        return dest
    finally:
        module.write_bytes(original)
        probe.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="e650b17")
    parser.add_argument("--candidate", default="5bb1cd2")
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--sizes", nargs="+", type=int, default=[1, 1024, 65536, 262144])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, choices=(1, 2, 3, 4), default=4)
    args = parser.parse_args()
    if sys.platform not in ("win32", "linux"):
        parser.error("the probe supports Windows and Linux")
    if args.cpu < 0 or any(n <= 0 or (n & (n - 1)) != 0 for n in args.sizes):
        parser.error("select a nonnegative CPU and positive power-of-two key counts")

    revisions = {label: output("git", "rev-parse", "--verify", f"{revision}^{{commit}}", cwd=ROOT)
                 for label, revision in (("baseline", args.baseline), ("candidate", args.candidate))}
    target = next(line.removeprefix("host: ") for line in output("rustc", "-vV").splitlines()
                  if line.startswith("host: "))
    rows = []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="rivet-keyspace-") as folder:
        scratch = Path(folder)
        workspace = scratch / "source"
        subprocess.run(["git", "clone", "--shared", "--quiet", "--no-checkout", str(ROOT), str(workspace)], check=True)
        env = os.environ.copy()
        env["CARGO_TARGET_DIR"] = str(Path(env.get("CARGO_TARGET_DIR", scratch / "target")).resolve())
        if target.endswith("windows-msvc"):
            env.setdefault("RUSTFLAGS", "-Ctarget-feature=+crt-static")
        binaries = {label: build(workspace, revision, label, target, scratch, env)
                    for label, revision in revisions.items()}
        pin(args.cpu)
        for run, label in enumerate(ORDER[:2*args.rounds], 1):
            for keys in args.sizes:
                proc = subprocess.run([binaries[label], "--exact", TEST, "--nocapture", "--test-threads=1"],
                                      env=dict(env, RIVET_IDX_KEYS=str(keys)), stdout=subprocess.PIPE,
                                      stderr=subprocess.STDOUT, text=True)
                if proc.returncode:
                    raise RuntimeError(proc.stdout)
                metrics = next(json.loads(line.split("KEYSPACE ", 1)[1]) for line in proc.stdout.splitlines()
                               if "KEYSPACE " in line)
                rows.append(dict(run=run,variant=label,keys=keys,metrics=metrics))
                print(f"{label} {keys:,} keys: GET {metrics['get_ns']:.1f}, SET {metrics['set_ns']:.1f} ns",flush=True)
                report = dict(timestamp=datetime.now(timezone.utc).isoformat(), cpu_lp=args.cpu,
                              compiler=output("rustc", "--version"), machine=platform.platform(), target=target,
                              rustflags=env.get("RUSTFLAGS", ""), revisions=revisions, includes_network=False,
                              alloc_tuple=["allocation_calls_including_realloc","alloc_bytes_requested","net_bytes"],
                              rows=rows)
                args.output.write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")


if __name__ == "__main__":
    main()
