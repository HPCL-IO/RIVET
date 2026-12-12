"""Build two complete versions of the wire module into one private executable."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tempfile
import tomllib

from storage.compare import pin


ROOT = Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def copy_wire(directory, label, revision):
    rev = git("rev-parse", "--verify", "--end-of-options", revision + "^{commit}").decode().strip()
    paths = git("ls-tree", "-r", "--name-only", rev, "--", "src/server/wire.rs", "src/server/wire")
    for path in paths.decode().splitlines():
        file = directory / label / Path(path).relative_to("src/server")
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(git("show", f"{rev}:{path}"))
    return rev


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="deee0a3e")
    parser.add_argument("--candidate", default="a31d052")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--assembly", type=Path)
    parser.add_argument("--cpu", required=True, type=int)
    args = parser.parse_args()
    if args.cpu < 0 or args.output.exists() or (args.assembly and args.assembly.exists()):
        parser.error("Choose a nonnegative CPU and fresh output paths")
    with tempfile.TemporaryDirectory(prefix="rivet-wire-") as scratch:
        root = Path(scratch)
        revisions = {k: copy_wire(root, k, getattr(args, k)) for k in ("baseline", "candidate")}
        shutil.copyfile(ROOT / "benches/wire/headers.rs", root / "headers.rs")
        dependencies = {"bytes", "itoa", "smallvec"}
        manifest = ['[package]', 'name="headers"', 'edition="2024"', 'version="0.1.0"',
                    '[[bin]]', 'name="headers"', 'path="headers.rs"', '[features]', 'server=[]',
                    '[profile.release]', 'codegen-units=1', '[dependencies]']
        for package in tomllib.loads(git("show", revisions["candidate"] + ":Cargo.lock").decode())["package"]:
            if package["name"] in dependencies:
                manifest.append('{name}="={version}"'.format(**package))
        (root / "Cargo.toml").write_text("\n".join(manifest) + "\n", encoding="ascii")
        env = dict(os.environ, CARGO_TARGET_DIR=str(root / "target"))
        subprocess.run(["cargo", "rustc", "--offline", "--release", "--", "--emit=asm=headers.s,link"],
                       cwd=root, env=env, check=True)
        release = root / "target/release"
        exe = release / ("headers.exe" if sys.platform == "win32" else "headers")
        if args.assembly:
            shutil.copyfile(root / "headers.s", args.assembly)
        pin(args.cpu)
        lines = subprocess.check_output([str(exe)], cwd=root, text=True).splitlines()
        samples = []
        for line in lines:
            wire, case, pair, side, frames, elapsed, checksum = line.split()
            samples.append(dict(wire=wire, case=case, pair=int(pair), side=side, frames=int(frames),
                                elapsed_ns=int(elapsed), checksum=int(checksum)))
        assert len(samples) == 160
        for a, b in zip(samples[::2], samples[1::2]):
            assert a["side"] != b["side"]
            assert all(a[key] == b[key] for key in ("wire", "case", "pair", "checksum", "frames"))
        result = dict(revisions=revisions, rustc=subprocess.check_output(["rustc", "-vV"], text=True).splitlines(),
                      cpu=args.cpu, sha256=hashlib.sha256(exe.read_bytes()).hexdigest(), samples=samples)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
        for wire, case in sorted({(s["wire"], s["case"]) for s in samples}):
            rows = [s for s in samples if (s["wire"], s["case"]) == (wire, case)]
            base, new = [[s["elapsed_ns"] / s["frames"] for s in rows if s["side"] == k] for k in revisions]
            print(wire, case, statistics.median(base), statistics.median(new), sum(b < a for a, b in zip(base, new)))


if __name__ == "__main__":
    main()
