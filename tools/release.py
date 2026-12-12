"""Package the two tested target directories and a rootless Linux OCI image."""
import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def tar(entries):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as archive:
        for name, (data, mode) in sorted(entries.items()):
            item = tarfile.TarInfo(name)
            item.mode = mode
            item.size = len(data)
            archive.addfile(item, io.BytesIO(data))
    return buf.getvalue()


def notices():
    cargo = ["cargo", "metadata", "--locked", "--format-version", "1", "--features", "server,client,uring"]
    packages = json.loads(subprocess.check_output(cargo, cwd=ROOT))["packages"]
    text = []
    for pkg in sorted(packages, key=lambda p: (p["name"], p["version"])):
        if not pkg["source"]:
            continue
        path = Path(pkg["manifest_path"]).parent
        text.append(f"\n{pkg['name']} {pkg['version']} | {pkg['license']} | {pkg['repository'] or ''}\n")
        files = sorted(p for p in path.iterdir() if p.is_file() and p.name.upper().startswith(("LICENSE", "COPYING", "NOTICE")))
        for file in files:
            text.append(file.read_text(encoding="utf-8", errors="replace"))
        if pkg["name"] == "lua-src":
            header = next(path.glob("lua-5.1.*/lua.h")).read_text()
            start = header.rindex("Copyright (C)")
            text.append(header[start:header.index("*/", start)])
    return "\n".join(text).encode()


def zipped(path, files):
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as out:
        for name, data in sorted(files.items()):
            out.writestr(name, data)
    with zipfile.ZipFile(path) as result:
        assert result.testzip() is None
        assert all(result.read(name) == data for name, data in files.items())


def image(path, version, bins, notice):
    layers = {f"usr/bin/{k}": (data, 0o555) for k, data in bins.items()}
    layers["usr/share/rivet/THIRD-PARTY-NOTICES.txt"] = (notice, 0o444)
    layers["usr/share/rivet/LICENSE"] = ((ROOT / "LICENSE").read_bytes(), 0o444)
    layer = tar(layers)
    blobs = {}

    def add(kind, data):
        digest = sha(data)
        blobs["blobs/sha256/" + digest] = (data, 0o444)
        return {"mediaType": "application/vnd.oci.image." + kind, "size": len(data), "digest": "sha256:" + digest}

    compressed = add("layer.v1.tar+gzip", gzip.compress(layer, mtime=0))
    config = add("config.v1+json", json_bytes({"architecture": "amd64", "os": "linux",
        "config": {"User": "65532:65532", "Entrypoint": ["/usr/bin/rivet-server"],
                   "ExposedPorts": {"6379/tcp": {}, "6380/tcp": {}}},
        "rootfs": {"type": "layers", "diff_ids": ["sha256:" + sha(layer)]}}))
    manifest = add("manifest.v1+json", json_bytes({"schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json", "config": config, "layers": [compressed]}))
    manifest["annotations"] = {"org.opencontainers.image.ref.name": "localhost/rivet:" + version}
    blobs["oci-layout"] = (json_bytes({"imageLayoutVersion": "1.0.0"}), 0o444)
    blobs["index.json"] = (json_bytes({"schemaVersion": 2, "manifests": [manifest]}), 0o444)
    path.write_bytes(tar(blobs))
    with tarfile.open(path) as outer:
        def blob(desc):
            b = outer.extractfile("blobs/sha256/" + desc["digest"].split(":")[1]).read()
            assert desc["size"] == len(b) and "sha256:" + sha(b) == desc["digest"]
            return b
        m = json.loads(blob(json.load(outer.extractfile("index.json"))["manifests"][0]))
        cfg = json.loads(blob(m["config"]))
        raw = gzip.decompress(blob(m["layers"][0]))
        assert cfg["rootfs"]["diff_ids"] == ["sha256:" + sha(raw)]
        with tarfile.open(fileobj=io.BytesIO(raw)) as filesystem:
            for name, b in bins.items():
                assert filesystem.extractfile("usr/bin/" + name).read() == b


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--windows", type=Path, required=True)
    p.add_argument("--linux", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    version = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=ROOT))["packages"][0]["version"]
    prefix = "rivet-" + version
    a.out.mkdir(parents=True, exist_ok=True)
    notice = notices()
    docs = {"SERVER.md": (ROOT / "SERVER.md").read_bytes(), "LICENSE": (ROOT / "LICENSE").read_bytes(), "THIRD-PARTY-NOTICES.txt": notice}
    sources = {f"rivet/{f.relative_to(ROOT).as_posix()}": f.read_bytes()
               for folder in ("src", "examples", "tests", "benches", "tools", "deploy", "bindings")
               for f in (ROOT / folder).rglob("*") if f.is_file() and "__pycache__" not in f.parts}
    for f in [".gitignore", "Cargo.toml", "Cargo.lock", "LIBRARY.md", "LICENSE", "README.md", "SERVER.md"]:
        sources["rivet/" + f] = (ROOT / f).read_bytes()
    zipped(a.out / (prefix + "-source.zip"), sources)
    for item in (ROOT / "deploy").iterdir():
        docs[item.name] = item.read_bytes()
    docs["tools/migrate.py"] = (ROOT / "tools/migrate.py").read_bytes()
    docs["tools/backup.py"] = (ROOT / "tools/backup.py").read_bytes()
    windows = {n + ".exe": (a.windows / (n + ".exe")).read_bytes() for n in ("rivet-server", "rivet-cli")}
    linux = {n: (a.linux / n).read_bytes() for n in ("rivet-server", "rivet-cli")}
    zipped(a.out / (prefix + "-windows-x64.zip"), windows | docs)
    linux_tar = {n: (b, 0o555) for n, b in linux.items()} | {n: (b, 0o444) for n, b in docs.items()}
    linux_path = a.out / (prefix + "-linux-amd64.tar.gz")
    linux_path.write_bytes(gzip.compress(tar(linux_tar), mtime=0))
    with tarfile.open(linux_path) as archive:
        for name, (data, mode) in linux_tar.items():
            assert archive.extractfile(name).read() == data and archive.getmember(name).mode == mode
    image(a.out / (prefix + "-linux-amd64.oci.tar"), version, linux, notice)
    names = [prefix + end for end in ("-source.zip", "-windows-x64.zip", "-linux-amd64.tar.gz", "-linux-amd64.oci.tar")]
    (a.out / (prefix + "-SHA256SUMS")).write_text("".join(f"{sha((a.out / n).read_bytes())}  {n}\n" for n in names), encoding="ascii", newline="\n")


if __name__ == "__main__":
    main()

