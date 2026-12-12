"""Verify cache invalidations using persistent RESP2 and RESP3 connections."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import select
import socket
import tempfile

from verify_network import port, process, wait_for


class Wire:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), 4)
        self.stream = self.sock.makefile("rb", buffering=0)

    def close(self):
        self.stream.close()
        self.sock.close()

    def reply(self):
        tag = self.stream.read(1)
        line = self.stream.readline().removesuffix(b"\r\n")
        if tag == b":":
            return int(line)
        if tag in (b"+", b"-"):
            return tag + line
        if tag in (b"$", b"="):
            n = int(line)
            if n < 0:
                return None
            data = self.stream.read(n)
            assert self.stream.read(2) == b"\r\n"
            return data
        if tag == b"_":
            return None
        if tag == b"%":
            return {self.reply(): self.reply() for _ in range(int(line))}
        if tag in (b"*", b">", b"~"):
            return [self.reply() for _ in range(int(line))]
        raise ValueError((tag, line))

    def send(self, *words):
        chunks = [f"*{len(words)}\r\n".encode()]
        for word in words:
            raw = str(word).encode() if not isinstance(word, bytes) else word
            chunks.extend((f"${len(raw)}\r\n".encode(), raw, b"\r\n"))
        self.sock.sendall(b"".join(chunks))

    def call(self, *words):
        self.send(*words)
        return self.reply()

    def quiet(self):
        assert not select.select([self.sock], [], [], 0.06)[0]


def exercise(p, extra):
    with ExitStack() as stack:

        def client():
            c = Wire(p)
            stack.callback(c.close)
            return c

        a, b, c = client(), client(), client()
        a.call("HELLO", 3)
        a.send("CLIENT", "REPLY", "OFF")
        a.send("SET", "reply-control", "saved")
        a.sock.sendall(b"*1\r\n$4\r\nPING\r\n" * 256)
        assert a.call("CLIENT", "REPLY", "ON") == b"+OK"
        a.send("CLIENT", "REPLY", "SKIP")
        a.send("PING")
        assert a.call("GET", "reply-control") == b"saved"
        assert a.call("TOUCH", "reply-control", "absent-key", "reply-control") == 2
        assert a.call("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "aa:", "PREFIX", "bb:") == b"+OK"
        b.call("MSET", "aa:1", "a", "bb:1", "b", "aa:2", "c")
        assert sorted([sorted(a.reply()[1]), sorted(a.reply()[1])]) == [[b"aa:1", b"aa:2"], [b"bb:1"]]
        a.call("CLIENT", "TRACKING", "OFF")
        assert a.call("CLIENT", "TRACKING", "ON", "NOLOOP") == b"+OK"
        assert a.call("GET", "cache:one") is None
        b.call("SET", "cache:one", "one")
        assert a.reply() == [b"invalidate", [b"cache:one"]]
        b.call("SET", "cache:one", "two")
        a.quiet()
        assert a.call("GET", "cache:one") == b"two"
        a.call("SET", "cache:one", "own")
        a.quiet()
        a.call("CLIENT", "TRACKING", "OFF")
        assert (
            a.call("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "tracked:") == b"+OK"
        )
        b.call("SET", "other", "1")
        a.quiet()
        b.call("SET", "tracked:first", "1")
        assert a.reply() == [b"invalidate", [b"tracked:first"]]
        if extra:
            b.call("MULTI", "ROLLBACK")
            b.call("SET", "tracked:tx", "word")
            b.call("INCR", "tracked:tx")
            assert b.call("EXEC").startswith(b"-EXECABORT")
            a.quiet()
        b.call("SET", "tracked:ttl", "1", "PX", 180)
        assert a.reply() == [b"invalidate", [b"tracked:ttl"]]
        assert a.reply() == [b"invalidate", [b"tracked:ttl"]]
        a.call("CLIENT", "TRACKING", "OFF")
        cid = c.call("CLIENT", "ID")
        c.call("SUBSCRIBE", "__redis__:invalidate")
        assert a.call("CLIENT", "TRACKING", "ON", "REDIRECT", cid, "OPTIN") == b"+OK"
        assert a.call("CLIENT", "GETREDIR") == cid
        a.call("GET", "optin")
        b.call("SET", "optin", "1")
        c.quiet()
        a.call("CLIENT", "CACHING", "YES")
        a.call("GET", "optin")
        b.call("SET", "optin", "2")
        assert c.reply() == [b"message", b"__redis__:invalidate", [b"optin"]]
        b.call("FLUSHDB")
        assert c.reply() == [b"message", b"__redis__:invalidate", None]


def notifications(p, extra):
    with ExitStack() as stack:
        writer, listener = Wire(p), Wire(p)
        stack.callback(writer.close)
        stack.callback(listener.close)
        writer.call("FLUSHDB")
        old = writer.call("CONFIG", "GET", "notify-keyspace-events")[1]
        stack.callback(writer.call, "CONFIG", "SET", "notify-keyspace-events", old)
        assert writer.call("CONFIG", "SET", "notify-keyspace-events", "EA") == b"+OK"
        listener.call("PSUBSCRIBE", "__keyevent@0__:*")

        def check(event, key):
            assert listener.reply() == [
                b"pmessage",
                b"__keyevent@0__:*",
                b"__keyevent@0__:" + event,
                key,
            ]

        writer.call("SET", "a", "1")
        check(b"set", b"a")
        writer.call("INCR", "a")
        check(b"incrby", b"a")
        writer.call("DEL", "a")
        check(b"del", b"a")
        writer.call("HSET", "h", "f", "x")
        check(b"hset", b"h")
        writer.call("HDEL", "h", "f")
        check(b"hdel", b"h")
        check(b"del", b"h")
        writer.call("LPUSH", "l", "x")
        check(b"lpush", b"l")
        writer.call("LMOVE", "l", "q", "RIGHT", "LEFT")
        check(b"lpush", b"q")
        check(b"rpop", b"l")
        check(b"del", b"l")
        writer.call("SET", "timed", "yes", "PX", 150)
        check(b"set", b"timed")
        check(b"expire", b"timed")
        check(b"expired", b"timed")
        if extra:
            writer.call("MULTI", "ROLLBACK")
            writer.call("HSET", "h", "f", "1")
            writer.call("INCR", "h")
            assert writer.call("EXEC").startswith(b"-EXECABORT")
            listener.quiet()
        assert writer.call("CONFIG", "SET", "notify-keyspace-events", "K$") == b"+OK"
        listener.call("SUBSCRIBE", "__keyspace@0__:a")
        writer.call("SET", "a", "hello")
        assert listener.reply() == [b"message", b"__keyspace@0__:a", b"set"]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    p.add_argument("--disposable-redis-port", type=int)
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        resp, native = port(), port()
        env = dict(
            os.environ,
            RIVET_REDIS_BIND=f"127.0.0.1:{resp}",
            RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
        )
        with process(args.server, [], env, Path(tmp) / "server.log") as child:

            def ready():
                with socket.create_connection(("127.0.0.1", resp), 1):
                    return True

            wait_for(ready, [child])
            exercise(resp, True)
            notifications(resp, True)
    if args.disposable_redis_port:
        exercise(args.disposable_redis_port, False)
        notifications(args.disposable_redis_port, False)
    print(
        "Tracking, redirect, broadcast, expiration, opt-in, NOLOOP, flush and rollback passed"
    )


if __name__ == "__main__":
    main()
