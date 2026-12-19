"""Exercise incremental backup and restore against a disposable S3-compatible bucket."""
import argparse
import json
import os
import re
import secrets
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import redis
from verify_network import companion, port, process, wait_for

BLOCK_SIZE = 4 * 1024 * 1024


class BackupError(Exception):
    pass


class Repository:
    def __init__(self, tool, url, endpoint):
        uri = urlsplit(url)
        self.tool = tool
        self.url = url
        self.endpoint = endpoint
        self.bucket = uri.hostname
        self.prefix = uri.path.strip("/")
        self.s3 = boto3.client("s3", endpoint_url=endpoint)

    def run(self, *args, env=None):
        command = [str(self.tool), "--repository", self.url, "--endpoint", self.endpoint, *args]
        result = subprocess.run(command, capture_output=True, text=True, env=env, timeout=300)
        if result.returncode:
            raise BackupError(result.stderr.strip())
        return result.stdout

    def object_key(self, kind, identifier):
        return "/".join(filter(None, [self.prefix, kind, identifier]))

    def length(self, key):
        return self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"]

    def manifest(self, identifier):
        body = self.s3.get_object(Bucket=self.bucket, Key=self.object_key("manifests", identifier))["Body"]
        with body:
            return json.loads(body.read())


def push(repo, redis_port, base=None):
    env = dict(os.environ, RIVET_BACKUP_URL=f"redis://127.0.0.1:{redis_port}")
    output = repo.run("push", *(["--base", base] if base else []), env=env)
    match = re.fullmatch(r"Manifest ([0-9a-f]{64}) at revision (\d+), uploaded (\d+) journal bytes\n", output)
    assert match, output
    return match[1], int(match[2]), int(match[3])


def restore(repo, identifier, output):
    printed = repo.run("restore", identifier, str(output))
    match = re.fullmatch(r"Restored revision (\d+)\n", printed)
    assert match, printed
    return int(match[1])


def verify(server, repo, root):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
               RIVET_NATIVE_BIND=f"127.0.0.1:{np}", RIVET_JOURNAL=str(root / "live.rvlog"))
    value = secrets.token_bytes(BLOCK_SIZE + 65536)
    output = root / "backup.rvlog"
    with process(server, [], env, root / "primary.log") as child, redis.Redis(port=rp) as client:
        wait_for(client.ping, [child])
        client.set("large", value)
        first, _, first_sent = push(repo, rp)
        assert first_sent > BLOCK_SIZE
        client.set("small", b"next")
        second, revision, uploaded = push(repo, rp, first)
        assert first != second and 0 < uploaded < BLOCK_SIZE
        repeat, _, uploaded = push(repo, rp, second)
        assert repeat == second and uploaded == 0
        assert restore(repo, second, output) == revision
        try:
            restore(repo, first, output)
        except BackupError as error:
            assert "already exists" in str(error), error
        else:
            raise AssertionError("existing restore destination overwritten")
    env["RIVET_JOURNAL"] = str(output)
    with process(server, [], env, root / "restore.log") as child, redis.Redis(port=rp) as client:
        wait_for(client.ping, [child])
        assert client.get("large") == value and client.get("small") == b"next"
        assert client.info("persistence")["rivet_journal_revision"] == revision
    block = repo.manifest(second)["blocks"][-1]
    key = repo.object_key("blocks", block)
    size = repo.length(key)
    repo.s3.put_object(Bucket=repo.bucket, Key=key, Body=b"x" * size)
    corrupt = root / "corrupt.rvlog"
    try:
        restore(repo, second, corrupt)
    except BackupError as error:
        assert "invalid journal block" in str(error) and not corrupt.exists(), error
    else:
        raise AssertionError("corrupt block restored")
    print(f"S3 backup: {first_sent} initial bytes, partial upload after append, zero-byte retry, restore and corruption checks passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--repository", required=True, help="disposable s3://bucket/prefix")
    parser.add_argument("--endpoint", required=True)
    args = parser.parse_args()
    server = args.server.resolve()
    repository = Repository(companion(server, "rivet-backup"),
                            args.repository.rstrip("/") + "/" + secrets.token_hex(12), args.endpoint)
    with tempfile.TemporaryDirectory() as tmp:
        verify(server, repository, Path(tmp))
