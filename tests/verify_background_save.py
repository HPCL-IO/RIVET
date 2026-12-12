"""Verify snapshot consistency and concurrent access while the snapshot writer is active."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import shutil
import tempfile
import time

import redis
from verify_network import port, process, wait_for


def memory_kib(pid):
    lines = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {line.partition(":")[0]: int(line.split()[1]) for line in lines
            if line.startswith(("VmRSS:", "VmHWM:"))}


def verify(server, root, rss_report=None):
    snapshot = root / "primary.rvt"
    copy = root / "copy.rvt"
    key = root / "storage.key"
    key.write_bytes(secrets.token_bytes(32))
    data = secrets.token_bytes(128 * 1024)
    env = dict(os.environ, RIVET_SNAPSHOT=str(snapshot), RIVET_SNAPSHOT_SECONDS="3600",
               RIVET_STORAGE_KEY_FILE=str(key), RIVET_RING_CAPACITY="16")

    def instance(path):
        redis_port, native_port = port(), port()
        while redis_port == native_port:
            native_port = port()
        settings = dict(env, RIVET_REDIS_BIND=f"127.0.0.1:{redis_port}",
                        RIVET_NATIVE_BIND=f"127.0.0.1:{native_port}", RIVET_SNAPSHOT=str(path))
        return (process(server, [], settings, path.with_suffix(".log")),
                redis.Redis(host="127.0.0.1", port=redis_port, protocol=2, socket_timeout=120))

    running, client = instance(snapshot)
    with running as child, client as c:
        wait_for(c.ping, [child])
        groups = 64 if rss_report else 8
        for group in range(groups):
            with c.pipeline(transaction=False) as pipe:
                for i in range(16):
                    pipe.set(f"blob:{group * 16 + i}", data)
                pipe.execute()
        c.set("version", "before")
        deadline = int(time.time() * 1000) + 600000
        c.pexpireat("version", deadline)
        c.hset("fields", mapping={"old": "visible"})
        c.select(3)
        c.set("db3", "before")
        c.select(0)
        assert c.info("persistence")["rdb_changes_since_last_save"] > 0
        before = memory_kib(child.pid) if rss_report else {}
        # Keep the writer observable between 50 ms polls even on fast storage.
        if not rss_report:
            assert c.config_set("rdb-key-save-delay", 2000)
        c.bgsave()
        assert c.info("persistence")["rdb_bgsave_in_progress"] == 1
        try:
            c.bgsave()
        except redis.ResponseError:
            pass
        else:
            raise AssertionError("concurrent snapshot was accepted")
        c.set("version", "after")
        c.set("new", "live")
        c.delete("blob:127")
        c.hset("fields", mapping={"old": "changed", "new": "yes"})
        c.select(3)
        c.set("db3", "after")
        c.select(0)
        assert c.info("persistence")["rdb_bgsave_in_progress"] == 1
        wait_for(lambda: not c.info("persistence")["rdb_bgsave_in_progress"], [child], 120)
        if rss_report:
            after = memory_kib(child.pid)
            evidence = {"payload_bytes": groups * 16 * len(data), "rss_before_kib": before["VmRSS"],
                        "peak_before_kib": before["VmHWM"], "peak_after_kib": after["VmHWM"],
                        "rss_after_kib": after["VmRSS"], "encrypted": True}
            rss_report.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf8")
            assert after["VmHWM"] < 2 * before["VmRSS"], evidence
        assert c.info("persistence")["rdb_last_bgsave_status"] == "ok"
        assert c.info("persistence")["rdb_changes_since_last_save"] == 5
        shutil.copyfile(snapshot, copy)
        # Establish both connections before the timed overlap. A localhost
        # address fallback can otherwise outlast a complete SAVE on Windows.
        with c.client() as writer, ThreadPoolExecutor(max_workers=1) as pool:
            assert writer.ping()
            pending = pool.submit(writer.save)
            wait_for(lambda: c.info("persistence")["rdb_bgsave_in_progress"], [child], 15)
            assert c.get("version") == b"after"
            assert pending.result(120)
        if not rss_report:
            assert c.config_set("rdb-key-save-delay", 0)
        assert snapshot.stat().st_size < copy.stat().st_size
        assert c.info("persistence")["rdb_changes_since_last_save"] == 0
        published = root / "published.rvt"
        snapshot.rename(published)
        snapshot.mkdir()
        try:
            c.save()
        except redis.ResponseError:
            assert c.info("persistence")["rdb_last_bgsave_status"] == "err"
        else:
            raise AssertionError("SAVE acknowledged a failed file replacement")
        snapshot.rmdir()
        published.rename(snapshot)
        assert c.save()
        assert c.info("persistence")["rdb_last_bgsave_status"] == "ok"

    running, client = instance(copy)
    with running as child, client as c:
        wait_for(c.ping, [child], 120)
        assert c.get("version") == b"before"
        assert c.pexpiretime("version") == deadline
        assert c.hgetall("fields") == {b"old": b"visible"}
        assert not c.exists("new")
        assert c.get("blob:127") == data
        c.select(3)
        assert c.get("db3") == b"before"
    print("Encrypted SAVE and BGSAVE remained responsive and restored the captured multi-DB state")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--rss-report", type=Path, help="measure resident memory with a 128 MiB dataset on Linux")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        verify(args.server.resolve(), Path(directory), args.rss_report)
