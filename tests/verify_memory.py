"""Exercise eviction selection, rollback and restart using isolated servers."""

import argparse
import os
from pathlib import Path
import tempfile

import redis
from verify_network import port, process, wait_for


def expect_oom(call):
    try:
        call()
    except redis.ResponseError as err:
        assert isinstance(err, redis.exceptions.OutOfMemoryError) or "OOM" in str(
            err
        ), err
    else:
        raise AssertionError("expected OOM")


def verify(server):
    rp, np = port(), port()
    while np == rp:
        np = port()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{rp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
            RIVET_CONFIG=str(root / "settings"),
            RIVET_JOURNAL=str(root / "journal"),
            RIVET_FSYNC="always",
        )
        with (
            process(server, [], env, root / "first.log") as p,
            redis.Redis(port=rp, protocol=2) as r,
        ):
            wait_for(r.ping, [p])
            for policy in [
                "allkeys-lru",
                "allkeys-lfu",
                "allkeys-random",
                "volatile-lru",
                "volatile-lfu",
                "volatile-random",
                "volatile-ttl",
            ]:
                r.config_set("maxmemory", 0)
                r.flushall()
                r.set("cold", "a" * 32, px=60000)
                r.set("warm", "a" * 32, px=120000)
                r.set("fixed", "a" * 32)
                for _ in range(4):
                    r.get("warm")
                    r.get("fixed")
                assert r.object("freq", "warm") > r.object("freq", "cold")
                stats = r.info("memory")
                before = stats["used_memory_dataset"]
                assert stats["used_memory"] == before + stats["used_memory_overhead"]
                assert stats["used_memory_overhead"] > 0
                assert before == sum(
                    r.memory_usage(k) for k in ["cold", "warm", "fixed"]
                )
                r.config_set("maxmemory-policy", policy)
                r.config_set("maxmemory", before)
                assert r.set("next", "b" * 32)
                assert r.info("memory")["used_memory_dataset"] <= before and r.dbsize() == 3
                if not policy.endswith("random"):
                    assert not r.exists("cold"), policy
                if policy.startswith("volatile"):
                    assert r.exists("fixed")
                keys = sorted(r.keys())
                expect_oom(lambda: r.set("huge", "b" * 4000))
                assert sorted(r.keys()) == keys
            r.config_set("maxmemory", 0)
            r.flushall()
            r.set("num", "1")
            r.set("pad", "a" * 10)
            total = r.info("memory")["used_memory_dataset"]
            r.config_set("maxmemory-policy", "noeviction")
            r.config_set("maxmemory", total)
            expect_oom(lambda: r.set("more", "1"))
            assert r.incr("num") == 2
            with r.client() as c:
                c.execute_command("MULTI", "ROLLBACK")
                c.execute_command("DEL", "pad")
                c.execute_command("SET", "more", "b" * 100)
                expect_oom(lambda: c.execute_command("EXEC"))
            assert r.get("pad") == b"a" * 10 and not r.exists("more")
            assert r.execute_command("RVBIGKEYS", 1)[0][0] == b"pad"
            assert r.config_rewrite()
            p.kill()
            p.wait(5)
        with (
            process(server, [], env, root / "second.log") as p,
            redis.Redis(port=rp, protocol=2) as r,
        ):
            wait_for(r.ping, [p])
            assert r.info("memory")["used_memory_dataset"] == total
            assert r.config_get("maxmemory-policy") == {
                "maxmemory-policy": "noeviction"
            }
            assert r.get("num") == b"2"
            expect_oom(lambda: r.set("new", "1"))
    print(
        "Eight eviction policies, exact access counts, memory inspection, atomic OOM and restart passed"
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    verify(p.parse_args().server.resolve())
