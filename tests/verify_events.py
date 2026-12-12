"""Exercise sharded channels, pattern snapshots and durable stream delivery."""
import argparse
import os
from pathlib import Path
import tempfile

import redis
from verify_network import port, process, wait_for


def verify(server):
    rp, np = port(), port()
    while np == rp:
        np = port()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_JOURNAL=str(root / "events.rvlog"), RIVET_FSYNC="always", RIVET_RING_CAPACITY="8")
        with process(server, [], env, root / "first.log") as p, redis.Redis(port=rp, protocol=2) as r:
            wait_for(r.ping, [p])
            with r.pubsub() as shard, r.pubsub() as regular:
                shard.ssubscribe("same")
                regular.subscribe("same")
                assert shard.get_sharded_message(timeout=3)["type"] == "ssubscribe"
                assert regular.get_message(timeout=3)["type"] == "subscribe"
                assert r.spublish("same", "sharded") == 1
                assert r.publish("same", "ordinary") == 1
                assert shard.get_sharded_message(timeout=3)["data"] == b"sharded"
                assert regular.get_message(timeout=3)["data"] == b"ordinary"
                assert r.pubsub_shardchannels() == [b"same"]
            r.mset({"topic:a": "a", "else": "b"})
            epoch, rev, snap = r.execute_command("RVSNAPSHOT", "MATCH", "topic:*")
            assert snap == [b"topic:a", b"a"]
            r.set("other", 1)
            r.delete("topic:a")
            r.set("topic:b", "b")
            cursor, changes = r.execute_command("RVCHANGES", epoch, rev, 1, "MATCH", "topic:*")
            assert changes == [] and cursor == rev + 1
            new, changes = r.execute_command("RVCHANGES", epoch, cursor, 2, "MATCH", "topic:*")
            assert new == rev + 3 and [v[1:] for v in changes] == [[b"topic:a", None], [b"topic:b", b"b"]]
            initial = r.xadd("news", {"message": "one"})
            for i in range(20):
                r.xadd("news", {"message": str(i)})
            p.kill()
            p.wait(5)
        with process(server, [], env, root / "second.log") as p, redis.Redis(port=rp, protocol=2) as r:
            wait_for(r.ping, [p])
            rows = r.xread({"news": initial})[0][1]
            assert [row[1][b"message"] for row in rows] == [str(i).encode() for i in range(20)]
    print("Channel isolation, consistent filtered cursors and durable subscriber replay passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    verify(p.parse_args().server.resolve())
