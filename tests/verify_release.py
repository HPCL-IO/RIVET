"""Verify committed release content and run the packaged server and CLI locally."""
import argparse
import contextlib
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import tarfile
import tempfile
import time
import uuid
import zipfile


ROOT = Path(__file__).resolve().parents[1]


def digest(data):
    return hashlib.sha256(data).hexdigest()


def check(condition, message):
    if not condition:
        raise ValueError(message)


def source_revision(source):
    with zipfile.ZipFile(source) as files:
        revision = files.read("rivet/SOURCE-REVISION").decode().strip()
        check(len(revision) in (40, 64) and all(c in "0123456789abcdef" for c in revision), "invalid commit ID")
        raw = subprocess.check_output(["git", "ls-tree", "-r", "-z", revision], cwd=ROOT)
        expected = {"rivet/SOURCE-REVISION"}
        for entry in raw.split(b"\0"):
            if not entry:
                continue
            header, path = entry.split(b"\t",1)
            mode, kind, oid = header.decode().split()
            name = "rivet/" + path.decode()
            check(kind == "blob" and mode in ("100755", "100644"), f"unsupported source entry {name}")
            data = files.read(name)
            check(files.getinfo(name).external_attr >> 16 == int(mode, 8), f"source mode mismatch: {name}")
            hasher = hashlib.new("sha1" if len(oid) == 40 else "sha256")
            hasher.update(f"blob {len(data)}\0".encode())
            hasher.update(data)
            check(hasher.hexdigest() == oid, f"source blob mismatch: {name}")
            expected.add(name)
        check(len(files.namelist()) == len(expected) and set(files.namelist()) == expected,
              "source archive entries differ from the Git tree")
    return revision


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


def smoke(cli, alive, env=None, rvt2=False):
    def call(*args):
        return subprocess.run([*cli,*args], capture_output=True, env=env, timeout=20)
    probe_args, expected_probe = (("GET", "release:absent"), b"(nil)") if rvt2 else (("PING",), b"PONG")
    end = time.monotonic() + 30
    while True:
        probe = call(*probe_args)
        if probe.returncode == 0 and probe.stdout.strip() == expected_probe:
            break
        if not alive() or time.monotonic() >= end:
            raise RuntimeError(f"packaged server did not respond: {probe.stderr.decode(errors='replace')}")
        time.sleep(.1)
    verb, key, value = ("PUT", "example", "value") if rvt2 else ("SET", "release:key", "verified")
    for args, expected in [((verb, key, value), b"OK"), (("GET", key), value.encode())]:
        result = call(*args)
        check(result.returncode == 0 and result.stdout.strip() == expected, f"packaged CLI command failed: {args[0]}")


def native(binaries, root, suffix, version):
    for name, data in binaries.items():
        path = root / name
        path.write_bytes(data)
        path.chmod(0o755)
    redis, native_port = free_port(), free_port()
    while redis == native_port:
        native_port = free_port()
    env = {k:v for k,v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{redis}",RIVET_NATIVE_BIND=f"127.0.0.1:{native_port}")
    addr = f"127.0.0.1:{native_port}"
    cli = root / ("rivet-cli" + suffix)
    has_rvt2 = "rivet-native" + suffix in binaries
    servers = ["rivet-server", "rivet-native"] if has_rvt2 else ["rivet-server"]
    for name in servers:
        server = root / (name + suffix)
        check(subprocess.check_output([server, "--version"], env=env, text=True, timeout=20).strip()
              == f"{name} {version}", f"packaged {name} version mismatch")
        with (root / (name + ".log")).open("w+b") as log:
            process = subprocess.Popen([server], env=dict(env, RIVET_NATIVE_WORKERS="1"),
                                       cwd=root, stdout=log, stderr=log)
            try:
                if name == "rivet-server":
                    smoke([cli, "--addr", addr], lambda: process.poll() is None, env)
                if has_rvt2:
                    smoke([cli, "--rvt2", "--addr", addr], lambda: process.poll() is None, env, rvt2=True)
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(5)
                    raise


def companions_start(binaries, root):
    for name, data in binaries.items():
        path = root / name
        path.write_bytes(data)
        path.chmod(0o755)
        if name == "rivet-operator":
            result = subprocess.run([path], cwd=root, env={"KUBECONFIG": str(root / "missing-kubeconfig")},
                                    capture_output=True, timeout=20)
            check(result.returncode == 1 and b"Kubernetes API" in result.stderr,
                  f"packaged {name} did not report the missing cluster configuration")
            continue
        result = subprocess.run([path, "--help"], cwd=root, capture_output=True, timeout=20)
        check(result.returncode == 0 and b"usage" in result.stdout.lower(), f"packaged {name} did not print its usage")


def check_binary_checksums(manifest, files):
    expected = {name: digest(data) for name, data in files.items()}
    actual = {}
    for line in manifest.decode("ascii").splitlines():
        sha, name = line.split("  ", 1)
        check(name not in actual, f"duplicate binary checksum: {name}")
        actual[name] = sha
    check(actual == expected, "packaged binary checksums mismatch")


def embedded(sdk, folder, compiler, windows):
    for name, data in sdk.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    source = "tests/bindings/c_api.c"
    if windows:
        args = [compiler, "/nologo", "/std:c11", "/MT", "/W4", "/WX", "/Ibindings/c", source,
                "/link", "lib/rivet_c.lib", "kernel32.lib", "ntdll.lib", "userenv.lib", "ws2_32.lib",
                "dbghelp.lib", "/OUT:c_api.exe"]
        executable = "c_api.exe"
    else:
        args = [compiler, "-std=c11", "-Wall", "-Wextra", "-Werror", "-Ibindings/c", source,
                "lib/librivet_c.a", "-lutil", "-lrt", "-lpthread", "-lm", "-ldl", "-lc",
                "-lgcc_eh", "-lgcc", "-lc", "-o", "c_api"]
        executable = "c_api"
    subprocess.run(args, cwd=folder, check=True, timeout=120)
    subprocess.run([folder / executable], cwd=folder, check=True, timeout=30)
    print(f"Linked and ran {source} against the packaged static library")


def oci(archive, linux, revision, version, temporary, podman):
    with tarfile.open(archive) as outer:
        index = json.load(outer.extractfile("index.json"))
        check(len(index["manifests"]) == 1, "expected one image manifest")
        ref = index["manifests"][0]
        def read(desc):
            content = outer.extractfile("blobs/" + desc["digest"].replace(":","/")).read()
            check(len(content) == desc["size"] and desc["digest"] == "sha256:"+digest(content), "bad OCI descriptor")
            return content
        manifest = json.loads(read(ref))
        config = json.loads(read(manifest["config"]))
        check(config["architecture"] == "amd64" and config["os"] == "linux", "unexpected OCI target")
        check(config["config"]["User"] == "65532:65532" and config["config"]["Entrypoint"] == ["/usr/bin/rivet-server"],
              "unexpected OCI runtime configuration")
        check(config["config"]["Labels"]["org.opencontainers.image.revision"] == revision, "OCI revision mismatch")
        check(config["config"]["Labels"]["org.opencontainers.image.version"] == version, "OCI version mismatch")
        layer = gzip.decompress(read(manifest["layers"][0]))
        check(config["rootfs"]["diff_ids"] == ["sha256:"+digest(layer)], "bad uncompressed OCI layer")
        with tarfile.open(fileobj=io.BytesIO(layer)) as filesystem:
            for name,data in linux.items():
                check(filesystem.getmember("usr/bin/" + name).mode == 0o555, f"incorrect OCI permissions: {name}")
                check(filesystem.extractfile("usr/bin/"+name).read() == data, f"Linux and OCI binaries differ: {name}")
            if "rivet-native" in linux:
                check_binary_checksums(filesystem.extractfile("usr/share/rivet/BINARY-SHA256SUMS").read(),
                                       {"usr/bin/" + name: data for name, data in linux.items()})
            check(not any(n.startswith(("lib/","lib64/","usr/lib/")) for n in filesystem.getnames()), "expected a scratch image")
        if not podman:
            return
        token = uuid.uuid4().hex
        name, tag = "rivet-release-"+token, "localhost/rivet-release-smoke:"+token
        ref["annotations"]["org.opencontainers.image.ref.name"] = tag
        disposable = temporary / "local-image.tar"
        with tarfile.open(disposable, "w") as out:
            for member in outer:
                if member.name == "index.json":
                    content = json.dumps(index).encode()
                    member.size = len(content)
                    out.addfile(member,io.BytesIO(content))
                elif member.isfile():
                    out.addfile(member,outer.extractfile(member))
    with contextlib.ExitStack() as cleanup:
        def remove(*args):
            subprocess.run([podman,*args],capture_output=True,timeout=30)
        subprocess.run([podman,"load","-i",disposable],check=True,timeout=180)
        cleanup.callback(remove,"image","rm",tag)
        run = [podman, "run", "--detach", "--pull=never", "--network=none", "--read-only",
               "--cap-drop=ALL", "--security-opt=no-new-privileges"]
        servers = ["rivet-server", "rivet-native"] if "rivet-native" in linux else ["rivet-server"]
        for program in servers:
            container = name if program == "rivet-server" else name + "-native"
            entry = [] if program == "rivet-server" else ["--entrypoint", "/usr/bin/rivet-native",
                                                          "--env", "RIVET_NATIVE_WORKERS=1"]
            subprocess.run([*run, "--name", container, *entry, tag], check=True, timeout=45)
            cleanup.callback(remove, "rm", "--force", container)
            command = [podman, "exec", container]
            actual = subprocess.check_output([*command, "/usr/bin/" + program, "--version"], text=True, timeout=20)
            check(actual.strip() == f"{program} {version}", f"OCI {program} version mismatch")
            cli = [*command, "/usr/bin/rivet-cli"]
            if program == "rivet-server":
                smoke(cli, lambda: True)
            if "rivet-native" in linux:
                smoke([*cli, "--rvt2", "--addr", "127.0.0.1:6380"], lambda: True, rvt2=True)


def check_measured_artifacts(report, version, windows, linux):
    check(report["version"] == version, "measurement version mismatch")
    for system, files in (("windows", windows), ("linux", linux)):
        measured = report[system]
        actual = {Path(name).name: digest(data) for name, data in files.items()}
        check(measured["artifacts_sha256"] == actual, f"{system} build differs from measured artifacts")
        server = "rivet-server.exe" if system == "windows" else "rivet-server"
        check(measured["server_sha256"] == actual[server], f"{system} measured server mismatch")
    print(f"Matched {len(windows) + len(linux)} native artifacts to the release measurements")


def verify(directory, podman, compiler, measurements=None):
    host_x64 = platform.machine().lower() in ("x86_64", "amd64")
    if compiler:
        check(host_x64 and platform.system() in ("Windows", "Linux"), "--cc requires an x64 Windows or Linux host")
    sums, = directory.glob("rivet-*-SHA256SUMS")
    prefix = sums.name.removesuffix("-SHA256SUMS")
    version = prefix.removeprefix("rivet-")
    contents = dict()
    for line in sums.read_text(encoding="ascii").splitlines():
        sha, name = line.split("  ")
        check(Path(name).name == name and name not in contents, "unsafe or duplicate checksum entry")
        contents[name] = sha
    expected = {prefix+s for s in ("-source.zip","-windows-x64.zip","-linux-amd64.tar.gz","-linux-amd64.oci.tar")}
    check(set(contents) == expected, "incomplete release checksums")
    for name, sha in contents.items():
        check(digest((directory/name).read_bytes()) == sha, f"checksum mismatch: {name}")
    source = directory/(prefix+"-source.zip")
    revision = source_revision(source)
    with zipfile.ZipFile(source) as archive:
        programs = ["rivet-server", "rivet-cli"]
        if "rivet/src/bin/native.rs" in archive.namelist():
            programs.append("rivet-native")
        companions, linux_companions = [], []
        if "rivet/ha/Cargo.toml" in archive.namelist():
            companions = ["rivet-quorum", "rivet-shards", "rivet-regions", "rivet-gateway", "rivet-memcached",
                          "rivet-migrate", "rivet-backup", "rivet-cdc"]
            linux_companions = ["rivet-upgrade", "rivet-operator"]
        if measurements:
            check(Path(measurements).name == measurements and measurements.endswith(".json"), "expected the measurement report filename")
            report = json.loads(archive.read("rivet/tests/results/" + measurements))
        c_files = {name:archive.read("rivet/" + name) for name in ("bindings/c/rivet.h", "tests/bindings/c_api.c")}
        performance_files = set()
        if "rivet/tools/pgo/build.sh" in archive.namelist():
            performance_files = {name.removeprefix("rivet/") for name in archive.namelist()
                                 if name.startswith(("rivet/benches/results/", "rivet/tests/results/", "rivet/tools/pgo/"))}
            performance_files.update(name.removeprefix("rivet/") for name in archive.namelist()
                                     if name.startswith("rivet/benches/") and name.endswith(".md"))
    required = {"deploy/windows/Install-RivetService.ps1","deploy/kubernetes/crd.yaml","deploy/rivet.container",
                "bindings/python/rivet.py","bindings/java/io/hpcl/rivet/Client.java","gateway/README.md",
                "ha/README.md",".github/assets/rivet-logo-light.svg"}
    required.update(performance_files)
    with zipfile.ZipFile(directory/(prefix+"-windows-x64.zip")) as archive:
        check(required <= set(archive.namelist()), "missing Windows runtime assets")
        check(archive.read("SOURCE-REVISION").decode().strip()==revision,"Windows revision mismatch")
        windows = {name + ".exe":archive.read(name + ".exe") for name in programs}
        windows_companions = {name + ".exe":archive.read(name + ".exe") for name in companions}
        check(all(data.startswith(b"MZ") for data in windows_companions.values()), "invalid Windows companion")
        windows_sdk = {name:archive.read(name) for name in (*c_files, "lib/rivet_c.lib")}
        if "rivet-native" in programs:
            check_binary_checksums(archive.read("BINARY-SHA256SUMS"),
                                   windows | windows_companions | {"lib/rivet_c.lib": windows_sdk["lib/rivet_c.lib"]})
    with tarfile.open(directory/(prefix+"-linux-amd64.tar.gz")) as archive:
        check(required <= set(archive.getnames()), "missing Linux runtime assets")
        if performance_files:
            for script in ("tools/pgo/build.sh", "tools/pgo/rustc.sh"):
                check(archive.getmember(script).mode & 0o111, f"packaged script is not executable: {script}")
        check(archive.extractfile("SOURCE-REVISION").read().decode().strip()==revision,"Linux revision mismatch")
        linux = {name:archive.extractfile(name).read() for name in programs}
        linux_extra = {name:archive.extractfile(name).read() for name in companions + linux_companions}
        check(all(data.startswith(b"\x7fELF") for data in linux_extra.values()), "invalid Linux companion")
        for name in programs + companions + linux_companions:
            check(archive.getmember(name).mode == 0o555, f"incorrect Linux executable permissions: {name}")
        linux_sdk = {name:archive.extractfile(name).read() for name in (*c_files, "lib/librivet_c.a")}
        if "rivet-native" in programs:
            check_binary_checksums(archive.extractfile("BINARY-SHA256SUMS").read(),
                                   linux | linux_extra | {"lib/librivet_c.a": linux_sdk["lib/librivet_c.a"]})
    for name, data in c_files.items():
        check(windows_sdk[name] == linux_sdk[name] == data, f"packaged C source mismatch: {name}")
    if measurements:
        check_measured_artifacts(report, version,
                                 windows | windows_companions | {"rivet_c.lib": windows_sdk["lib/rivet_c.lib"]},
                                 linux | linux_extra | {"librivet_c.a": linux_sdk["lib/librivet_c.a"]})
    with tempfile.TemporaryDirectory() as folder:
        temporary = Path(folder)
        if host_x64:
            if os.name == "nt":
                native(windows, temporary, ".exe", version)
                companions_start(windows_companions, temporary)
                if compiler:
                    embedded(windows_sdk, temporary, compiler, True)
            elif platform.system() == "Linux":
                native(linux, temporary, "", version)
                companions_start(linux_extra, temporary)
                if compiler:
                    embedded(linux_sdk, temporary, compiler, False)
        oci(directory/(prefix+"-linux-amd64.oci.tar"),linux | linux_extra,revision,version,temporary,podman)
    print(f"Verified release tree {revision}, four SHA-256 entries, binary distributions and OCI contents")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--podman", help="also launch the scratch image using this Podman executable")
    p.add_argument("--cc", help="compile and run the packaged C test using the host x64 MSVC or Linux C compiler")
    p.add_argument("--measurements", help="compare all native artifacts with a report in tests/results")
    args = p.parse_args()
    verify(args.out, args.podman, args.cc, args.measurements)
