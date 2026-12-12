"""Verify two Windows servers over temporary loopback OpenSSH forwards."""

import argparse
import base64
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import uuid

import redis

from verify_network import port, wait_for


SSH = ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
       "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5"]
HIDDEN = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def powershell(host, script):
    program = "$ErrorActionPreference='Stop'\n$ProgressPreference='SilentlyContinue'\n" + script
    encoded = base64.b64encode(program.encode("utf-16-le")).decode("ascii")
    return ["ssh", *SSH, "-T", host, "powershell.exe", "-NoProfile",
            "-NonInteractive", "-EncodedCommand", encoded]


class Peer:
    def __init__(self, host, run_id, error_log):
        self.host = host
        self.run_id = run_id
        self.error_log = error_log
        self.session = None
        self.prefix = f"$dir=Join-Path ([IO.Path]::GetTempPath()) 'rivet-link-{run_id}'\n"

    def execute(self, script):
        return subprocess.check_output(powershell(self.host, self.prefix + script), text=True,
                                       stderr=self.error_log, timeout=35, creationflags=HIDDEN).strip()

    def create(self):
        return self.execute(
            f"if ($env:COMPUTERNAME -eq '{os.environ['COMPUTERNAME'].replace(chr(39), chr(39) * 2)}') "
            "{ throw 'Expected a second Windows host' }\n"
            "if (Test-Path -LiteralPath $dir) { throw 'Run directory already exists' }\n"
            "[IO.Directory]::CreateDirectory($dir) | Out-Null\n"
            f"[IO.File]::WriteAllText((Join-Path $dir 'run-id.txt'),'{self.run_id}')\n"
            "[Console]::WriteLine($dir.Replace('\\','/'))"
        )

    def command(self, action, *ports):
        extra = "".join(f" -{name} {int(value)}" for name, value in ports)
        return f"& (Join-Path $dir 'cross_host_peer.ps1') -Action {action} -RunId {self.run_id}{extra}"

    def start(self, redis_port, native_port, primary=0):
        assert self.session is None
        cmd = self.command("Run", ("RedisPort", redis_port), ("NativePort", native_port),
                           ("PrimaryPort", primary))
        self.session = subprocess.Popen(powershell(self.host, self.prefix + cmd),
                                        stdin=subprocess.DEVNULL, stdout=self.error_log,
                                        stderr=self.error_log, creationflags=HIDDEN)

    def stop(self):
        if self.session is not None:
            self.execute(self.command("Stop"))
            self.session.wait(timeout=15)
            self.session = None

    def remove(self):
        self.stop()
        self.execute(
            "$marker=Join-Path $dir 'run-id.txt'\n"
            "$base=[IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\\')\n"
            "$target=[IO.Path]::GetFullPath($dir)\n"
            "if ([IO.Path]::GetDirectoryName($target) -ne $base) { throw 'Unexpected parent' }\n"
            f"if ([IO.Path]::GetFileName($target) -ne 'rivet-link-{self.run_id}') {{ throw 'Unexpected target' }}\n"
            f"if ([IO.File]::ReadAllText($marker) -ne '{self.run_id}') {{ throw 'Run marker mismatch' }}\n"
            "if ((Get-Item -LiteralPath $target).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Unexpected reparse point' }\n"
            "if (Test-Path -LiteralPath (Join-Path $dir 'cross_host_peer.ps1')) {\n"
            f"  $status={self.command('Status')} | ConvertFrom-Json\n"
            "  if ($status.running) { throw 'Peer is still running' }\n}\n"
            "Remove-Item -LiteralPath $target -Recurse -Force\n"
            "if (Test-Path -LiteralPath $target) { throw 'Peer directory remains' }"
        )


def stop_process(proc):
    if proc.poll() is None:
        proc.terminate()
    proc.wait(timeout=15)


@contextmanager
def forwarding(host, direction, source_port, target_port, log):
    spec = f"127.0.0.1:{source_port}:127.0.0.1:{target_port}"
    process = subprocess.Popen(["ssh", *SSH, "-o", "ExitOnForwardFailure=yes", "-NT",
                                direction, spec, host], stdin=subprocess.DEVNULL,
                               stdout=log, stderr=log, creationflags=HIDDEN)
    try:
        yield process
    finally:
        stop_process(process)


def fixture(i, epoch):
    size = [0, 1, 31, 256, 1027, 4096][i % 6]
    return hashlib.shake_256(f"rivet-test-{epoch}-{i}".encode("ascii")).digest(size)


def key(i):
    return b"\x00host:\xff" + i.to_bytes(4, "big")


def view(node, keys, expected):
    assert node.mget(keys) == expected


def verify(server, host, root):
    assert os.name == "nt"
    if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.@-]*", host) is None:
        raise ValueError("expected an OpenSSH host alias")
    token = uuid.uuid4().hex
    executable = root / "rivet-server.exe"
    shutil.copyfile(server, executable)
    local_hash = hashlib.sha256(executable.read_bytes()).hexdigest()
    with (root / "ssh.log").open("wb") as ssh_log, ExitStack() as stack:
        peer = Peer(host, token, ssh_log)
        remote = peer.create()
        stack.callback(peer.remove)
        subprocess.run(["scp", *SSH, "-q", str(executable), str(Path(__file__).with_name("cross_host_peer.ps1")),
                        f"{host}:{remote}/"], check=True, timeout=90, stderr=ssh_log, creationflags=HIDDEN)
        remote_facts = json.loads(peer.execute(peer.command("Ports")))
        assert remote_facts["sha256"] == local_hash
        replica_port, native_port, reverse_port = remote_facts["ports"]
        ports = set()
        while len(ports) < 3:
            ports.add(port())
        primary_port, primary_native, control_port = ports
        env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
        env.update(RIVET_REDIS_BIND=f"127.0.0.1:{primary_port}", RIVET_NATIVE_BIND=f"127.0.0.1:{primary_native}",
                   RIVET_JOURNAL=str(root / "primary.journal"), RIVET_FSYNC="always")
        primary_log = stack.enter_context((root / "primary.log").open("wb"))
        primary = subprocess.Popen([executable], cwd=root, env=env, stdout=primary_log,
                                   stderr=primary_log, creationflags=HIDDEN)
        stack.callback(stop_process, primary)
        peer.start(replica_port, native_port)
        stack.callback(peer.stop)

        def connect(listen):
            return stack.enter_context(redis.Redis(host="127.0.0.1", port=listen, protocol=2,
                                       single_connection_client=True, socket_timeout=12,
                                       socket_connect_timeout=1))

        def link_up(node):
            return node.info("replication").get("master_link_status") == "up"

        def count(node, name):
            return node.info("replication")[name]

        def wait_revision(node, mark):
            assert node.execute_command("RVWAITREV", *mark, 10000) == 1

        def readonly(node):
            try:
                node.set(b"forbidden", b"write")
            except redis.ReadOnlyError:
                return
            raise AssertionError("replica accepted an application write")

        control = stack.enter_context(forwarding(host, "-L", control_port, replica_port, ssh_log))
        reverse = stack.enter_context(ExitStack())

        def restore():
            return reverse.enter_context(forwarding(host, "-R", reverse_port, primary_port, ssh_log))

        upstream = restore()
        p, r = connect(primary_port), connect(control_port)
        wait_for(p.ping, [primary])
        wait_for(r.ping, [peer.session, control])
        keys = [key(i) for i in range(96)]
        initial = [fixture(i, 0) for i in range(96)]
        changed = [fixture(i, 1) for i in range(96)]
        deadline = int(time.time() * 1000) + 3600000
        assert p.mset(dict(zip(keys, initial))) and p.pexpireat(keys[-1], deadline)
        p.select(3)
        assert p.set(b"\x00db3", b"three\xff")
        p.select(0)
        assert r.execute_command("REPLICAOF", "127.0.0.1", reverse_port)
        wait_for(lambda: link_up(r), [primary, peer.session, control, upstream], seconds=25)
        mark = p.execute_command("RVREPLREV")
        wait_revision(r, mark)
        assert p.wait(1, 10000) == 1
        assert p.execute_command("WAITAOF", 1, 1, 10000) == [1, 1]
        readonly(r)
        view(r, keys, initial)
        assert r.pexpiretime(keys[-1]) == deadline
        r.select(3)
        assert r.get(b"\x00db3") == b"three\xff"
        r.select(0)
        full = count(r, "rivet_full_syncs")
        partial = count(r, "rivet_partial_syncs")
        assert full >= 1

        reverse.close()
        wait_for(lambda: not link_up(r) and count(p, "connected_slaves") == 0, seconds=25)
        with p.pipeline(transaction=True) as tx:
            tx.mset(dict(zip(keys, changed))).pexpireat(keys[-1], deadline).execute()
        cut = p.execute_command("RVREPLREV")
        assert cut[0] == mark[0] and cut[1] > mark[1]
        assert p.wait(1, 150) == 0
        assert r.execute_command("RVWAITREV", *cut, 150) == 0
        view(r, keys, initial)
        upstream = restore()
        wait_revision(r, cut)
        assert p.wait(1, 10000) == 1
        assert p.execute_command("WAITAOF", 1, 1, 10000) == [1, 1]
        view(r, keys, changed)
        assert r.pexpiretime(keys[-1]) == deadline
        full_after = count(r, "rivet_full_syncs")
        partial_after = count(r, "rivet_partial_syncs")
        assert full_after == full and partial_after > partial

        reverse.close()
        wait_for(lambda: not link_up(r) and count(p, "connected_slaves") == 0, seconds=25)
        r.close()
        peer.stop()
        stopped = json.loads(peer.execute(peer.command("Status")))
        assert not stopped["running"] and stopped["journal"]
        peer.start(replica_port, native_port, reverse_port)
        r = connect(control_port)
        wait_for(r.ping, [peer.session, control], seconds=25)
        assert not link_up(r)
        view(r, keys, changed)
        assert r.pexpiretime(keys[-1]) == deadline
        r.select(3)
        assert r.get(b"\x00db3") == b"three\xff"
        r.select(0)
        assert p.set(b"after-restart", b"\x00reconnected\xff")
        restart_mark = p.execute_command("RVREPLREV")
        upstream = restore()
        wait_revision(r, restart_mark)
        assert r.get(b"after-restart") == b"\x00reconnected\xff"
        assert p.wait(1, 10000) == 1

        reverse.close()
        wait_for(lambda: not link_up(r) and count(p, "connected_slaves") == 0, seconds=25)
        assert r.execute_command("REPLICAOF", "NO", "ONE")
        assert r.role()[0] == b"master"
        assert r.set(b"promoted", b"\x00new-primary\xff")
        promoted = r.execute_command("RVREPLREV")
        assert promoted[0] != restart_mark[0]
        assert p.get(b"promoted") is None
        assert p.execute_command("REPLICAOF", "127.0.0.1", control_port)
        wait_for(lambda: link_up(p), [primary, peer.session, control], seconds=25)
        wait_revision(p, promoted)
        assert r.wait(1, 10000) == 1
        assert r.execute_command("WAITAOF", 1, 1, 10000) == [1, 1]
        assert p.get(b"promoted") == b"\x00new-primary\xff"
        view(p, keys, changed)
        readonly(p)
        assert p.role()[0] == b"slave"
        return dict(protocol="RESP2", windows_hosts=2, same_binary_sha256=local_hash,
                    keys_per_view=len(keys), binary_bytes_per_view=sum(map(len, changed)),
                    initial_full_syncs=full, full_syncs_after_reconnect=full_after,
                    partial_syncs_before=partial, partial_syncs_after=partial_after,
                    revisions=[mark[1], cut[1], restart_mark[1], promoted[1]],
                    replica_revision_timeout_during_cut=0, replica_ack_timeout_during_cut=0,
                    durable_acks_before_restart=[1,1], offline_journal_readback=True,
                    absolute_expiry_preserved=True, second_database_preserved=True,
                    final_durable_acks=[1,1], final_roles=["replica", "primary"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--ssh-host", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rivet-link-local-") as directory:
        result = verify(args.server.resolve(strict=True), args.ssh_host, Path(directory))
    result["temporary_nodes_removed"] = True
    rendered = json.dumps(result, indent=2) + "\n"
    if args.output:
        args.output.write_bytes(rendered.encode())
    print(rendered, end="")
