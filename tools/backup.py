"""Push an incremental RIVET journal backup to S3 or restore a backup to a new journal."""
import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import boto3
from botocore.exceptions import ClientError


BLOCK_SIZE = 4 * 1024 * 1024


def digest(data):
    return hashlib.sha256(data).hexdigest()


def hash_id(value):
    if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("invalid SHA-256 identifier")
    return value


class Repository:
    def __init__(self, url, endpoint=None):
        uri = urlsplit(url)
        if uri.scheme != "s3" or not uri.hostname or uri.query or uri.fragment or uri.netloc != uri.hostname:
            raise ValueError("expected s3://bucket/optional-prefix")
        self.bucket = uri.hostname
        self.prefix = uri.path.strip("/")
        self.s3 = boto3.client("s3", endpoint_url=endpoint)

    def object_key(self, kind, identifier):
        return "/".join(filter(None, [self.prefix, kind, hash_id(identifier)]))

    def length(self, key):
        try:
            return self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"]
        except ClientError as error:
            if error.response["Error"]["Code"] not in {"404", "NotFound", "NoSuchKey"}:
                raise
            return None

    def put(self, key, data):
        try:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=data, IfNoneMatch="*")
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] not in {409, 412} or self.length(key) != len(data):
                raise

    def read(self, key, limit):
        result = self.s3.get_object(Bucket=self.bucket, Key=key)
        with result["Body"] as body:
            if result["ContentLength"] > limit:
                raise ValueError("backup object exceeds its size limit")
            data = body.read(limit + 1)
        if len(data) != result["ContentLength"]:
            raise ValueError("incomplete backup object")
        return data

    def manifest(self, identifier):
        raw = self.read(self.object_key("manifests", identifier), 64 * 1024 * 1024)
        if digest(raw) != identifier:
            raise ValueError("invalid manifest checksum")
        manifest = json.loads(raw)
        length = manifest["bytes"]
        blocks = manifest["blocks"]
        if (manifest["format"] != 1 or manifest["block_size"] != BLOCK_SIZE or
                not isinstance(length, int) or length <= 0 or not isinstance(blocks, list) or
                len(blocks) != (length + BLOCK_SIZE - 1) // BLOCK_SIZE):
            raise ValueError("invalid journal backup manifest")
        for block in blocks:
            hash_id(block)
        return manifest


def push(repo, source, base=None):
    token, revision, size = source.execute_command("RVBACKUP")
    source_id = token.decode("ascii")
    previous = repo.manifest(base) if base else None
    reusable = []
    if previous and previous["source"] == source_id and previous["bytes"] <= size and previous["revision"] <= revision:
        reusable = previous["blocks"][:previous["bytes"] // BLOCK_SIZE]
    blocks = []
    sent = 0
    for index, start in enumerate(range(0, size, BLOCK_SIZE)):
        count = min(BLOCK_SIZE, size - start)
        if index < len(reusable):
            identifier = reusable[index]
            if repo.length(repo.object_key("blocks", identifier)) == count:
                blocks.append(identifier)
                continue
        data = source.execute_command("RVBACKUP", token, start, count)
        if len(data) != count:
            raise ValueError("incomplete journal read")
        identifier = digest(data)
        key = repo.object_key("blocks", identifier)
        old = repo.length(key)
        if old is None:
            repo.put(key, data)
            sent += len(data)
        elif old != count:
            raise ValueError("stored block has an invalid length")
        blocks.append(identifier)
    manifest = dict(format=1, source=source_id, revision=revision, bytes=size, block_size=BLOCK_SIZE, blocks=blocks)
    raw = json.dumps(manifest, separators=(",", ":"), sort_keys=True).encode()
    identifier = digest(raw)
    repo.put(repo.object_key("manifests", identifier), raw)
    return identifier, revision, sent


def restore(repo, identifier, output):
    manifest = repo.manifest(identifier)
    if output.exists():
        raise FileExistsError(output)
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as stream:
        temp = Path(stream.name)
    try:
        with temp.open("wb") as stream:
            remaining = manifest["bytes"]
            for block in manifest["blocks"]:
                count = min(remaining, BLOCK_SIZE)
                data = repo.read(repo.object_key("blocks", block), count)
                if len(data) != count or digest(data) != block:
                    raise ValueError("invalid journal block")
                stream.write(data)
                remaining -= count
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temp, output)
        if os.name == "posix":
            directory = os.open(output.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        temp.unlink(missing_ok=True)
    return manifest["revision"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True, help="s3://bucket/optional-prefix")
    parser.add_argument("--endpoint", help="S3-compatible service URL")
    commands = parser.add_subparsers(dest="command", required=True)
    upload = commands.add_parser("push")
    upload.add_argument("--base", help="previous manifest ID")
    download = commands.add_parser("restore")
    download.add_argument("manifest")
    download.add_argument("output", type=Path)
    args = parser.parse_args()
    repository = Repository(args.repository, args.endpoint)
    if args.command == "push":
        import redis
        with redis.Redis.from_url(os.environ.get("RIVET_BACKUP_URL", "redis://127.0.0.1:6379"),
                                  protocol=2, decode_responses=False) as client:
            identifier, revision, sent = push(repository, client, args.base)
            print(f"Manifest {identifier} at revision {revision}, uploaded {sent} journal bytes")
    else:
        print(f"Restored revision {restore(repository, args.manifest, args.output)}")
