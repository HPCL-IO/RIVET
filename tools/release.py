"""Package the two tested target directories and a rootless Linux OCI image."""
import argparse
import gzip
import hashlib
import io
import json
import shutil
from pathlib import Path
import struct
import subprocess
import tarfile
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PROGRAMS = ("rivet-server", "rivet-native", "rivet-cli")
COMPANIONS = ("rivet-quorum", "rivet-shards", "rivet-regions", "rivet-gateway", "rivet-memcached",
              "rivet-migrate", "rivet-backup", "rivet-cdc")
LINUX_COMPANIONS = ("rivet-upgrade", "rivet-operator")
BUNDLED_LICENSES = {"lz4-sys": "liblz4/lib/LICENSE", "zstd-sys": "zstd/LICENSE"}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def binary_checksums(files):
    return "".join(f"{sha(data)}  {name}\n" for name, data in sorted(files.items())).encode("ascii")


def json_bytes(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()

def gzip_bytes(data):
    result = bytearray(gzip.compress(data, mtime=0))
    result[9] = 255
    return bytes(result)


def verify(condition, detail):
    if not condition:
        raise ValueError(detail)


def exclude_build_paths(binaries, roots):
    patterns = set()
    for root in roots:
        normalized = str(root).replace("\\", "/").rstrip("/")
        if not normalized or normalized.endswith(":"):
            continue
        for prefix in (normalized + "/", normalized.replace("/", "\\") + "\\"):
            for encoding in ("utf-8", "utf-16-le"):
                patterns.add(prefix.encode(encoding).lower())
    for name, data in binaries.items():
        folded = data.lower()
        if any(prefix in folded for prefix in patterns):
            raise ValueError(f"builder path present in release artifact: {name}")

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
    cargo = ["cargo", "metadata", "--locked", "--format-version", "1", "--features",
             "server,client,native-server,uring,uring-network,jemalloc"]
    packages = json.loads(subprocess.check_output(cargo, cwd=ROOT))["packages"]
    text = []
    for pkg in sorted(packages, key=lambda p: (p["name"], p["version"])):
        if not pkg["source"]:
            continue
        path = Path(pkg["manifest_path"]).parent
        text.append(f"\n{pkg['name']} {pkg['version']} | {pkg['license']} | {pkg['repository'] or ''}\n")
        files = sorted(p for p in path.iterdir() if p.is_file() and p.name.upper().startswith(("LICENSE", "COPYING", "NOTICE")))
        if pkg.get("license_file"):
            files.append(path / pkg["license_file"])
        if pkg["name"] in ("aws-lc-sys", "ring", "tikv-jemalloc-sys"):
            files.extend(p for p in path.rglob("*") if p.is_file() and p.parent != path
                         and p.name.upper().startswith(("LICENSE", "COPYING", "NOTICE")))
        if pkg["name"] in BUNDLED_LICENSES:
            files.append(path / BUNDLED_LICENSES[pkg["name"]])
        for file in sorted(set(files)):
            text.append(file.read_text(encoding="utf-8", errors="replace"))
        if pkg["name"] == "lua-src":
            header = next(path.glob("lua-5.1.*/lua.h")).read_text(encoding="utf-8")
            start = header.rindex("Copyright (C)")
            text.append(header[start:header.index("*/", start)])
    return "\n".join(text).encode()


def zipped(path, files, executable=()):
    with zipfile.ZipFile(path, "w") as out:
        for name, data in sorted(files.items()):
            entry = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            entry.create_system = 3
            entry.external_attr = (0o100755 if name in executable else 0o100644) << 16
            out.writestr(entry, data, compress_type=zipfile.ZIP_DEFLATED)
    with zipfile.ZipFile(path) as result:
        verify(result.testzip() is None and all(result.read(name) == data for name, data in files.items()),
               f"ZIP verification failed: {path.name}")


def image(path, version, revision, bins, docs):
    layers = {f"usr/bin/{k}": (data, 0o555) for k, data in bins.items()}
    layers["usr/share/rivet/BINARY-SHA256SUMS"] = (
        binary_checksums({"usr/bin/" + name: data for name, data in bins.items()}), 0o444)
    for name in ("THIRD-PARTY-NOTICES.txt", "LICENSE", "SOURCE-REVISION"):
        layers["usr/share/rivet/" + name] = (docs[name], 0o444)
    layer = tar(layers)
    blobs = {}

    def add(kind, data):
        digest = sha(data)
        blobs["blobs/sha256/" + digest] = (data, 0o444)
        return {"mediaType": "application/vnd.oci.image." + kind, "size": len(data), "digest": "sha256:" + digest}

    compressed = add("layer.v1.tar+gzip", gzip_bytes(layer))
    config = add("config.v1+json", json_bytes({"architecture": "amd64", "os": "linux",
        "config": {"User": "65532:65532", "Entrypoint": ["/usr/bin/rivet-server"],
                   "Labels": {"org.opencontainers.image.revision": revision, "org.opencontainers.image.version": version},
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
            verify(desc["size"] == len(b) and "sha256:" + sha(b) == desc["digest"], "invalid OCI blob")
            return b
        m = json.loads(blob(json.load(outer.extractfile("index.json"))["manifests"][0]))
        cfg = json.loads(blob(m["config"]))
        raw = gzip.decompress(blob(m["layers"][0]))
        verify(cfg["rootfs"]["diff_ids"] == ["sha256:" + sha(raw)], "invalid OCI layer")
        with tarfile.open(fileobj=io.BytesIO(raw)) as filesystem:
            for name, b in bins.items():
                verify(filesystem.extractfile("usr/bin/" + name).read() == b, f"invalid OCI executable: {name}")


def source_tree(revision):
    raw = subprocess.check_output(["git", "archive", "--format=tar", revision], cwd=ROOT)
    files, executable = {}, set()
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        for entry in archive:
            if entry.isdir():
                continue
            if not entry.isfile():
                raise ValueError(f"unsupported release source entry: {entry.name}")
            files[entry.name] = archive.extractfile(entry).read()
            if entry.mode & 0o111:
                executable.add(entry.name)
    return files, executable


def static_elf(data):
    if data[:7] != b"\x7fELF\x02\x01\x01" or struct.unpack_from("<H", data, 18)[0] != 62:
        raise ValueError("expected a Linux x86-64 ELF executable")
    start = struct.unpack_from("<Q", data, 32)[0]
    stride, count = struct.unpack_from("<HH", data, 54)
    if stride < 56 or not count or start + stride * count > len(data):
        raise ValueError("invalid ELF program headers")
    for i in range(count):
        off = start + i * stride
        kind, _, address, _, _, size = struct.unpack_from("<IIQQQQ", data, off)
        if kind == 3:
            raise ValueError("Linux release binary requires a dynamic interpreter")
        if kind == 2:
            if address + size > len(data) or size % 16:
                raise ValueError("invalid ELF dynamic section")
            for tag, _ in struct.iter_unpack("<QQ", data[address:address + size]):
                if tag == 0:
                    break
                if tag == 1:
                    raise ValueError("Linux release binary requires a shared library")


def portable_pe(data):
    pe = struct.unpack_from("<I", data, 60)[0]
    if data[:2] != b"MZ" or data[pe:pe+4] != b"PE\0\0":
        raise ValueError("expected a Windows executable")
    machine, count = struct.unpack_from("<HH", data, pe + 4)
    optional = pe + 24
    if machine != 0x8664 or struct.unpack_from("<H", data, optional)[0] != 0x20b:
        raise ValueError("expected a Windows x64 executable")
    table = optional + struct.unpack_from("<H", data, pe + 20)[0]
    sections = [struct.unpack_from("<IIII", data, table + 40*i + 8) for i in range(count)]
    def offset(rva):
        for _, virtual, size, raw in sections:
            if virtual <= rva < virtual + size and raw + rva - virtual < len(data):
                return raw + rva - virtual
        raise ValueError("invalid PE import RVA")
    directories = struct.unpack_from("<I", data, optional + 108)[0]
    for index, stride, name_field in ((1,20,12), (13,32,4)):
        if index >= directories:
            continue
        address, length = struct.unpack_from("<II", data, optional + 112 + 8 * index)
        if not address or not length:
            continue
        at = offset(address)
        for pos in range(at, at + length - stride + 1, stride):
            name_rva = struct.unpack_from("<I", data, pos + name_field)[0]
            if not name_rva:
                break
            name_at = offset(name_rva)
            dll = data[name_at:data.index(b"\0", name_at)].lower()
            if dll.startswith((b"vcruntime", b"msvcr", b"msvcp", b"concrt", b"ucrtbase", b"api-ms-win-crt-")):
                raise ValueError(f"Windows release requires a dynamic C runtime: {dll.decode()}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--windows", type=Path, required=True)
    p.add_argument("--linux", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--exclude-build-path", action="append", default=[], metavar="PATH",
                   help="reject an additional build machine path in any native binary or library (repeatable)")
    a = p.parse_args()
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    sources, executable = source_tree(revision)
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=ROOT))
    version = next(p["version"] for p in metadata["packages"] if Path(p["manifest_path"]).resolve() == ROOT / "Cargo.toml")
    prefix = "rivet-" + version
    a.out.mkdir(parents=True, exist_ok=True)
    docs = {name: data for name, data in sources.items()
            if name in ("LICENSE", "tests/bindings/c_api.c", "tests/verify_windows_service.ps1")
            or ("/" not in name and name.endswith(".md"))
            or (name.startswith((".github/assets/", "deploy/", "gateway/", "ha/", "bindings/", "tools/",
                                 "benches/", "tests/results/"))
                and not name.endswith((".rs", "Cargo.toml")))}
    for name in ("rivet.container", "rivet-data.volume"):
        docs[name] = sources["deploy/" + name]
    docs["THIRD-PARTY-NOTICES.txt"] = notices()
    docs["SOURCE-REVISION"] = (revision + "\n").encode()
    sources["SOURCE-REVISION"] = docs["SOURCE-REVISION"]
    windows = {n + ".exe": (a.windows / (n + ".exe")).read_bytes() for n in PROGRAMS + COMPANIONS}
    linux = {n: (a.linux / n).read_bytes() for n in PROGRAMS + COMPANIONS + LINUX_COMPANIONS}
    libraries = {"lib/rivet_c.lib": (a.windows / "rivet_c.lib").read_bytes(),
                 "lib/librivet_c.a": (a.linux / "librivet_c.a").read_bytes()}
    for name, data in libraries.items():
        verify(data.startswith(b"!<arch>\n") and b"rivet_open\x00" in data, f"invalid C static library: {name}")
    exclude_build_paths(windows | linux | libraries, [Path.home(), *a.exclude_build_path])
    for data in windows.values():
        portable_pe(data)
    for data in linux.values():
        static_elf(data)
    with tempfile.TemporaryDirectory(dir=a.out) as temporary:
        stage = Path(temporary)
        zipped(stage / (prefix + "-source.zip"), {"rivet/" + n:b for n,b in sources.items()},
               {"rivet/" + name for name in executable})
        win_sdk = windows | {"lib/rivet_c.lib": libraries["lib/rivet_c.lib"]}
        zipped(stage / (prefix + "-windows-x64.zip"), docs | win_sdk | {"BINARY-SHA256SUMS": binary_checksums(win_sdk)},
               set(windows) | executable)
        linux_lib = {"lib/librivet_c.a": libraries["lib/librivet_c.a"]}
        package_linux(stage, prefix, version, revision, linux,
                      docs | linux_lib | {"BINARY-SHA256SUMS": binary_checksums(linux | linux_lib)}, executable)
        names = sorted(p.name for p in stage.iterdir())
        sums = prefix + "-SHA256SUMS"
        (stage / sums).write_text("".join(f"{sha((stage / n).read_bytes())}  {n}\n" for n in names), encoding="ascii", newline="\n")
        for name in [*names, sums]:
            target = a.out / name
            if target.exists():
                verify(sha(target.read_bytes()) == sha((stage / name).read_bytes()),
                       f"refusing to replace a different release file: {target}")
        for name in [*names, sums]:
            target = a.out / name
            if not target.exists():
                with (stage / name).open('rb') as source, target.open('xb') as output:
                    shutil.copyfileobj(source, output)


def package_linux(stage, prefix, version, revision, linux, docs, executable):
    linux_tar = {n: (b, 0o555) for n, b in linux.items()}
    linux_tar.update({n: (b, 0o555 if n in executable else 0o444) for n, b in docs.items()})
    linux_path = stage / (prefix + "-linux-amd64.tar.gz")
    linux_path.write_bytes(gzip_bytes(tar(linux_tar)))
    with tarfile.open(linux_path) as archive:
        for name, (data, mode) in linux_tar.items():
            verify(archive.extractfile(name).read() == data and archive.getmember(name).mode == mode,
                   f"invalid Linux archive member: {name}")
    image(stage / (prefix + "-linux-amd64.oci.tar"), version, revision, linux, docs)


if __name__ == "__main__":
    main()

