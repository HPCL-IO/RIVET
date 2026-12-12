"""Exercise incremental backup and restore against a disposable S3-compatible bucket."""
import argparse
import os
import secrets
import sys
import tempfile
from pathlib import Path

import redis
from verify_network import port, process, wait_for

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from backup import BLOCK_SIZE, Repository, push, restore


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
        first, _, first_sent = push(repo, client)
        assert first_sent > BLOCK_SIZE
        client.set("small", b"next")
        second, revision, uploaded = push(repo, client, first)
        assert first != second and 0 < uploaded < BLOCK_SIZE
        repeat, _, uploaded = push(repo, client, second)
        assert repeat == second and uploaded == 0
        assert restore(repo, second, output) == revision
        try:
            restore(repo, first, output)
        except FileExistsError:
            pass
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
    except ValueError as error:
        assert "invalid journal block" in str(error) and not corrupt.exists()
    else:
        raise AssertionError("corrupt block restored")
    print(f"S3 backup: {first_sent} initial bytes, partial upload after append, zero-byte retry, restore and corruption checks passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--repository", required=True, help="disposable s3://bucket/prefix")
    parser.add_argument("--endpoint", required=True)
    args = parser.parse_args()
    repository = Repository(args.repository.rstrip("/") + "/" + secrets.token_hex(12), args.endpoint)
    with tempfile.TemporaryDirectory() as tmp:
        verify(args.server.resolve(), repository, Path(tmp))
